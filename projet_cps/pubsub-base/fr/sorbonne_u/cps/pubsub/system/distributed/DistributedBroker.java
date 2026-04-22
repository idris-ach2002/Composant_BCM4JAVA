package fr.sorbonne_u.cps.pubsub.system.distributed;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentStartException;
import fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationCI;
import fr.sorbonne_u.cps.gossip.connectors.GossipConnector;
import fr.sorbonne_u.cps.gossip.interfaces.GossipImplementationI;
import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.gossip.interfaces.GossipReceiverCI;
import fr.sorbonne_u.cps.gossip.interfaces.GossipSenderCI;
import fr.sorbonne_u.cps.gossip.ports.GossipReceiverInboundPort;
import fr.sorbonne_u.cps.gossip.ports.GossipSenderOutboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;
import fr.sorbonne_u.cps.pubsub.system.distributed.messages.AbstractDistributedGossipMessage;
import fr.sorbonne_u.cps.pubsub.system.distributed.messages.ChannelGossipMessage;
import fr.sorbonne_u.cps.pubsub.system.distributed.messages.ChannelGossipMessage.Kind;
import fr.sorbonne_u.cps.pubsub.system.distributed.messages.PublicationGossipMessage;
import fr.sorbonne_u.cps.pubsub.system.distributed.messages.RegistrationGossipMessage;

@OfferedInterfaces(offered = { RegistrationCI.class, PublishingCI.class, PrivilegedClientCI.class,
		GossipReceiverCI.class })
@RequiredInterfaces(required = { ReceivingCI.class, GossipSenderCI.class, AbnormalTerminationNotificationCI.class })
public class DistributedBroker extends Broker implements GossipImplementationI {
	protected static final Duration SEEN_RETENTION = Duration.ofMinutes(10);
	protected static final int BUFFER_LIMIT = 10;
	protected static final long FLUSH_PERIOD_MS = 100L;
	protected static final long FAILURE_LOG_COOLDOWN_MS = 5000L;

	protected final String[] neighbourBrokerIds;
	protected final Map<String, GossipSenderOutboundPort> gossipOutboundPorts;
	protected final Set<String> localClientURIs;
	protected final ConcurrentHashMap<String, Instant> seenGossipMessages;
	protected final int gossipExecutorIndex;
	protected final GossipReceiverInboundPort gossipInboundPort;
	protected final ConcurrentHashMap<String, ConcurrentLinkedQueue<GossipMessageI>> outboxBuffers;
	protected final int flushExecutorIndex;
	protected final ConcurrentHashMap<String, Long> lastFlushFailureLogs;

	protected DistributedBroker(String brokerId, String[] neighbourBrokerIds, int stdChannelQuota,
			int premiumChannelQuota, int publishThreads, int filterThreads, int receiveThreads, int wx, int wy)
			throws Exception {
		super(brokerId, DistributedBrokerPortURIs.registrationPortURI(brokerId),
				DistributedBrokerPortURIs.publishingPortURI(brokerId),
				DistributedBrokerPortURIs.privilegedPortURI(brokerId), stdChannelQuota, premiumChannelQuota,
				publishThreads, filterThreads, receiveThreads);

		this.neighbourBrokerIds = neighbourBrokerIds == null ? new String[0] : neighbourBrokerIds.clone();
		this.gossipOutboundPorts = new ConcurrentHashMap<String, GossipSenderOutboundPort>();
		this.localClientURIs = ConcurrentHashMap.newKeySet();
		this.seenGossipMessages = new ConcurrentHashMap<String, Instant>();
		this.outboxBuffers = new ConcurrentHashMap<String, ConcurrentLinkedQueue<GossipMessageI>>();
		this.lastFlushFailureLogs = new ConcurrentHashMap<String, Long>();

		String gossipPoolUri = "gossip-pool-" + brokerId;
		this.createNewExecutorService(gossipPoolUri, 1, false);
		this.gossipExecutorIndex = this.getExecutorServiceIndex(gossipPoolUri);
		this.gossipInboundPort = new GossipReceiverInboundPort(
				DistributedBrokerPortURIs.gossipReceiverPortURI(brokerId), this, this.gossipExecutorIndex);
		this.gossipInboundPort.publishPort();

		for (String neighbour : this.neighbourBrokerIds) {
			if (neighbour == null || neighbour.isEmpty() || neighbour.equals(brokerId)) {
				continue;
			}
			String outURI = DistributedBrokerPortURIs.gossipOutboundPortURI(brokerId, neighbour);
			GossipSenderOutboundPort out = new GossipSenderOutboundPort(outURI, this);
			out.publishPort();
			this.gossipOutboundPorts.put(neighbour, out);
		}

		String flushPoolUri = "flush-pool-" + brokerId;
		this.createNewExecutorService(flushPoolUri, 2, false);
		this.flushExecutorIndex = this.getExecutorServiceIndex(flushPoolUri);

		this.getTracer().setTitle("DistributedBroker<" + brokerId + ">");
		this.getTracer().setRelativePosition(wx, wy);
		this.traceMessage("[DBROKER " + brokerId + "] neighbours=" + Arrays.toString(this.neighbourBrokerIds) + "\n");
	}

	@Override
	public synchronized void start() throws ComponentStartException {
		super.start();
		this.scheduleTaskWithFixedDelay(o -> ((DistributedBroker) o).flushAllBuffers(), FLUSH_PERIOD_MS,
				FLUSH_PERIOD_MS, TimeUnit.MILLISECONDS);
		try {
			for (Map.Entry<String, GossipSenderOutboundPort> entry : this.gossipOutboundPorts.entrySet()) {
				GossipSenderOutboundPort out = entry.getValue();
				if (!out.connected()) {
					this.doPortConnection(out.getPortURI(),
							DistributedBrokerPortURIs.gossipReceiverPortURI(entry.getKey()),
							GossipConnector.class.getCanonicalName());
				}
			}
		} catch (Exception e) {
			throw new ComponentStartException(e);
		}
	}

	@Override
	public synchronized void finalise() throws Exception {
		this.traceMessage("Finalising: flushing remaining gossip messages...\n");
		this.flushAllBuffers();
		for (GossipSenderOutboundPort out : this.gossipOutboundPorts.values()) {
			this.safeDisconnect(out);
		}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws fr.sorbonne_u.components.exceptions.ComponentShutdownException {
		this.outboxBuffers.clear();
		this.safeUnpublish(this.gossipInboundPort);
		for (GossipSenderOutboundPort out : this.gossipOutboundPorts.values()) {
			this.safeDisconnect(out);
			this.safeUnpublish(out);
			this.safeDestroy(out);
		}
		super.shutdown();
	}

	@Override
	public String register(String receptionPortURI, RegistrationClass rc) throws AlreadyRegisteredException {
		String result = super.register(receptionPortURI, rc);
		this.localClientURIs.add(receptionPortURI);
		this.propagate(new RegistrationGossipMessage(this.brokerId, RegistrationGossipMessage.Kind.REGISTER,
				receptionPortURI, rc));
		return result;
	}

	@Override
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws UnknownIdentifierException, AlreadyRegisteredException {
		String result = super.modifyServiceClass(receptionPortURI, rc);
		this.propagate(new RegistrationGossipMessage(this.brokerId, RegistrationGossipMessage.Kind.MODIFY_SERVICE_CLASS,
				receptionPortURI, rc));
		return result;
	}

	@Override
	public void unregister(String receptionPortURI) throws UnknownIdentifierException {
		ArrayList<Channel> createdChannels = new ArrayList<Channel>();
		for (String channelName : this.findChannelNamesCreatedBy(receptionPortURI)) {
			Channel channel = this.channels.get(channelName);
			if (channel != null) {
				createdChannels.add(channel);
			}
		}
		super.unregister(receptionPortURI);
		this.localClientURIs.remove(receptionPortURI);
		for (Channel channel : createdChannels) {
			this.propagate(new ChannelGossipMessage(this.brokerId, Kind.DESTROY_NOW, receptionPortURI,
					channel.getName(), channel.getAuthorisedUsersRegularExpression()));
		}
		this.propagate(new RegistrationGossipMessage(this.brokerId, RegistrationGossipMessage.Kind.UNREGISTER,
				receptionPortURI, null));
	}

	@Override
	public void createChannel(String receptionPortURI, String channel, String authorisedUsers)
			throws UnknownIdentifierException, AlreadyExistingChannelException, ChannelQuotaExceededException {
		super.createChannel(receptionPortURI, channel, authorisedUsers);
		this.propagate(
				new ChannelGossipMessage(this.brokerId, Kind.CREATE, receptionPortURI, channel, authorisedUsers));
	}

	@Override
	public void modifyAuthorisedUsers(String receptionPortURI, String channel, String authorisedUsers)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.modifyAuthorisedUsers(receptionPortURI, channel, authorisedUsers);
		this.propagate(new ChannelGossipMessage(this.brokerId, Kind.MODIFY_AUTHORISED_USERS, receptionPortURI, channel,
				authorisedUsers));
	}

	@Override
	public void destroyChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.destroyChannel(receptionPortURI, channel);
		this.propagate(new ChannelGossipMessage(this.brokerId, Kind.DESTROY, receptionPortURI, channel, null));
	}

	@Override
	public void destroyChannelNow(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.destroyChannelNow(receptionPortURI, channel);
		this.propagate(new ChannelGossipMessage(this.brokerId, Kind.DESTROY_NOW, receptionPortURI, channel, null));
	}

	@Override
	public void publish(String publisherReceptionPortURI, String channel, MessageI message)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.publish(publisherReceptionPortURI, channel, message);
		this.propagate(new PublicationGossipMessage(this.brokerId, publisherReceptionPortURI, channel, message));
	}

	@Override
	public void publish(String publisherReceptionPortURI, String channel, ArrayList<MessageI> messages)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (messages == null || messages.isEmpty()) {
			return;
		}
		super.publish(publisherReceptionPortURI, channel, messages);
		for (MessageI message : messages) {
			if (message != null) {
				this.propagate(
						new PublicationGossipMessage(this.brokerId, publisherReceptionPortURI, channel, message));
			}
		}
	}

	@Override
	public void asyncPublishAndNotify(String publisherReceptionPortURI, String channel, MessageI message,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.asyncPublishAndNotify(publisherReceptionPortURI, channel, message, abnormalNotificationInboundPortURI);
		this.propagate(new PublicationGossipMessage(this.brokerId, publisherReceptionPortURI, channel, message));
	}

	@Override
	public void asyncPublishAndNotify(String publisherReceptionPortURI, String channel, ArrayList<MessageI> messages,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (messages == null || messages.isEmpty()) {
			return;
		}
		super.asyncPublishAndNotify(publisherReceptionPortURI, channel, messages, abnormalNotificationInboundPortURI);
		for (MessageI message : messages) {
			if (message != null) {
				this.propagate(
						new PublicationGossipMessage(this.brokerId, publisherReceptionPortURI, channel, message));
			}
		}
	}

	protected void propagate(AbstractDistributedGossipMessage message) {
		this.seenGossipMessages.put(message.gossipMessageURI(), message.timestamp());
		this.cleanupSeenMessages();
		this.sendToNeighbours(message, null);
	}

	protected void sendToNeighbours(GossipMessageI message, String neighbourToSkip) {
		for (String neighbourURI : this.gossipOutboundPorts.keySet()) {
			if (neighbourToSkip != null && neighbourToSkip.equals(neighbourURI)) {
				continue;
			}
			ConcurrentLinkedQueue<GossipMessageI> buffer = this.outboxBuffers.computeIfAbsent(neighbourURI,
					key -> new ConcurrentLinkedQueue<GossipMessageI>());
			buffer.add(message.copyWithNewEmitterURI(this.brokerId));
			if (buffer.size() >= BUFFER_LIMIT) {
				this.runTask(this.flushExecutorIndex, o -> ((DistributedBroker) o).flushBuffer(neighbourURI));
			}
		}
	}

	protected void flushAllBuffers() {
		for (String neighbourURI : this.outboxBuffers.keySet()) {
			this.flushBuffer(neighbourURI);
		}
	}

	protected void flushBuffer(String neighbourURI) {
		ConcurrentLinkedQueue<GossipMessageI> buffer = this.outboxBuffers.get(neighbourURI);
		if (buffer == null || buffer.isEmpty()) {
			return;
		}

		ArrayList<GossipMessageI> batch = new ArrayList<GossipMessageI>(BUFFER_LIMIT);
		GossipMessageI message;
		while ((message = buffer.poll()) != null) {
			batch.add(message);
		}
		if (batch.isEmpty()) {
			return;
		}

		GossipSenderOutboundPort port = this.gossipOutboundPorts.get(neighbourURI);
		try {
			if (port != null && port.connected()) {
				port.send(batch.toArray(new GossipMessageI[0]));
				return;
			}
			buffer.addAll(batch);
		} catch (Exception e) {
			buffer.addAll(batch);
			this.traceFlushFailure(neighbourURI);
		}
	}

	protected void traceFlushFailure(String neighbourURI) {
		long now = System.currentTimeMillis();
		Long previous = this.lastFlushFailureLogs.putIfAbsent(neighbourURI, now);
		if (previous == null || now - previous.longValue() >= FAILURE_LOG_COOLDOWN_MS) {
			this.lastFlushFailureLogs.put(neighbourURI, now);
			this.traceMessage("Batch send failed to " + neighbourURI + "\n");
		}
	}

	protected void cleanupSeenMessages() {
		Instant limit = Instant.now().minus(SEEN_RETENTION);
		this.seenGossipMessages.entrySet().removeIf(entry -> entry.getValue().isBefore(limit));
	}

	@Override
	public void receive(GossipMessageI[] gossipMessages) throws Exception {
		this.update(gossipMessages);
	}

	@Override
	public void update(GossipMessageI[] fromSender) {
		if (fromSender == null || fromSender.length == 0) {
			return;
		}
		ArrayList<GossipMessageI> toForward = new ArrayList<GossipMessageI>();
		for (GossipMessageI gm : fromSender) {
			if (!(gm instanceof AbstractDistributedGossipMessage)) {
				continue;
			}
			AbstractDistributedGossipMessage message = (AbstractDistributedGossipMessage) gm;
			Instant previous = this.seenGossipMessages.putIfAbsent(message.gossipMessageURI(), message.timestamp());
			if (previous != null) {
				continue;
			}
			message.accept(this);
			toForward.add(message);
		}
		this.cleanupSeenMessages();
		for (GossipMessageI gm : toForward) {
			String skip = gm instanceof AbstractDistributedGossipMessage
					? ((AbstractDistributedGossipMessage) gm).emitterURI()
					: null;
			this.sendToNeighbours(gm, skip);
		}
	}

	public void dispatchGossipMessage(RegistrationGossipMessage gm) {
		if (this.localClientURIs.contains(gm.clientReceptionURI)) {
			return;
		}
		switch (gm.kind) {
		case REGISTER:
		case MODIFY_SERVICE_CLASS:
			this.registerOrUpdateRemoteClient(gm.clientReceptionURI, gm.registrationClass);
			break;
		case UNREGISTER:
			this.unregisterRemoteClient(gm.clientReceptionURI);
			break;
		default:
			throw new IllegalStateException(
					"service[applyRegistrationGossip] kind du message n'est pas reconnu " + gm.kind);
		}
	}

	public void dispatchGossipMessage(ChannelGossipMessage gm) {
		switch (gm.kind) {
		case CREATE:
			this.createRemoteChannelIfAbsent(gm.creatorReceptionURI, gm.channel, gm.authorisedUsers);
			break;
		case MODIFY_AUTHORISED_USERS:
			this.updateRemoteAuthorisedUsersIfPresent(gm.channel, gm.authorisedUsers);
			break;
		case DESTROY:
			this.markRemoteChannelDestroyWhenDrained(gm.channel);
			this.cleanupIfDrained(gm.channel);
			break;
		case DESTROY_NOW:
			this.forceDestroyChannelLocally(gm.channel);
			this.purgeQueuesForChannel(gm.channel);
			break;
		default:
			throw new IllegalStateException("service[applyChannelGossip] kind du message n'est pas reconnu " + gm.kind);
		}
	}

	public void dispatchGossipMessage(PublicationGossipMessage gm) {
		this.enqueueRemotePublicationIfChannelOpen(gm.publisherReceptionPortURI, gm.channel, gm.message);
	}

	protected void safeDisconnect(GossipSenderOutboundPort out) {
		try {
			if (out != null && out.connected()) {
				this.doPortDisconnection(out.getPortURI());
			}
		} catch (Exception ignored) {
		}
	}

	protected void safeUnpublish(GossipReceiverInboundPort in) {
		try {
			if (in != null && in.isPublished()) {
				in.unpublishPort();
			}
		} catch (Exception ignored) {
		}
	}

	protected void safeUnpublish(GossipSenderOutboundPort out) {
		try {
			if (out != null && out.isPublished()) {
				out.unpublishPort();
			}
		} catch (Exception ignored) {
		}
	}

	protected void safeDestroy(GossipSenderOutboundPort out) {
		try {
			if (out != null) {
				out.destroyPort();
			}
		} catch (Exception ignored) {
		}
	}
}