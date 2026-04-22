package fr.sorbonne_u.cps.pubsub.system.distributed;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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
	protected static final long GOSSIP_ERROR_LOG_COOLDOWN_MS = 5000L;

	protected final String[] neighbourBrokerIds;
	protected final Map<String, GossipSenderOutboundPort> gossipOutboundPorts;
	protected final Set<String> localClientURIs;
	protected final ConcurrentHashMap<String, Instant> seenGossipMessages;
	protected final int gossipExecutorIndex;
	protected final GossipReceiverInboundPort gossipInboundPort;
	protected final ConcurrentHashMap<String, List<GossipMessageI>> outboxBuffers;
	protected final ConcurrentHashMap<String, Long> lastFlushFailureLogTimes;
	protected int flushExecutorIndex;

	protected DistributedBroker(
			String brokerId,
			String[] neighbourBrokerIds,
			int stdChannelQuota,
			int premiumChannelQuota,
			int publishThreads,
			int filterThreads,
			int receiveThreads,
			int wx,
			int wy) throws Exception {
		super(
				brokerId,
				DistributedBrokerPortURIs.registrationPortURI(brokerId),
				DistributedBrokerPortURIs.publishingPortURI(brokerId),
				DistributedBrokerPortURIs.privilegedPortURI(brokerId),
				stdChannelQuota,
				premiumChannelQuota,
				publishThreads,
				filterThreads,
				receiveThreads);

		this.neighbourBrokerIds = neighbourBrokerIds == null ? new String[0] : neighbourBrokerIds.clone();
		this.gossipOutboundPorts = new ConcurrentHashMap<String, GossipSenderOutboundPort>();
		this.localClientURIs = ConcurrentHashMap.newKeySet();
		this.seenGossipMessages = new ConcurrentHashMap<String, Instant>();
		this.lastFlushFailureLogTimes = new ConcurrentHashMap<String, Long>();

		this.createNewExecutorService("gossip-pool-" + brokerId, 1, false);
		this.gossipExecutorIndex = this.getExecutorServiceIndex("gossip-pool-" + brokerId);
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

		this.outboxBuffers = new ConcurrentHashMap<String, List<GossipMessageI>>();

		String poolURI = "flush-pool-" + brokerId;
		this.createNewExecutorService(poolURI, 2, false);
		this.flushExecutorIndex = this.getExecutorServiceIndex(poolURI);

		this.getTracer().setTitle("DistributedBroker<" + brokerId + ">");
		this.getTracer().setRelativePosition(wx, wy);
		this.traceMessage("[DBROKER " + brokerId + "] neighbours=" + Arrays.toString(this.neighbourBrokerIds) + "");
	}

	@Override
	public synchronized void start() throws ComponentStartException {
		super.start();

		this.scheduleTaskWithFixedDelay(o -> {
			for (String uri : ((DistributedBroker) o).outboxBuffers.keySet()) {
				((DistributedBroker) o).flushBuffer(uri);
			}
		}, 100, 100, TimeUnit.MILLISECONDS);

		try {
			for (Map.Entry<String, GossipSenderOutboundPort> e : this.gossipOutboundPorts.entrySet()) {
				GossipSenderOutboundPort out = e.getValue();
				if (!out.connected()) {
					this.doPortConnection(out.getPortURI(), DistributedBrokerPortURIs.gossipReceiverPortURI(e.getKey()),
							GossipConnector.class.getCanonicalName());
				}
			}
		} catch (Exception e) {
			throw new ComponentStartException(e);
		}
	}

	@Override
	public synchronized void finalise() throws Exception {
		this.traceMessage("Finalising: flushing remaining gossip messages...");
		for (String neighbourURI : this.outboxBuffers.keySet()) {
			this.flushBuffer(neighbourURI);
		}

		for (GossipSenderOutboundPort out : this.gossipOutboundPorts.values()) {
			try {
				if (out.connected()) {
					this.doPortDisconnection(out.getPortURI());
				}
			} catch (Exception ignore) {
			}
		}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws fr.sorbonne_u.components.exceptions.ComponentShutdownException {
		this.outboxBuffers.clear();
		try {
			if (this.gossipInboundPort != null && this.gossipInboundPort.isPublished()) {
				this.gossipInboundPort.unpublishPort();
			}
		} catch (Exception ignore) {
		}
		for (GossipSenderOutboundPort out : this.gossipOutboundPorts.values()) {
			try {
				if (out.connected()) {
					this.doPortDisconnection(out.getPortURI());
				}
			} catch (Exception ignore) {
			}
			try {
				if (out.isPublished()) {
					out.unpublishPort();
				}
			} catch (Exception ignore) {
			}
			try {
				out.destroyPort();
			} catch (Exception ignore) {
			}
		}
		super.shutdown();
	}

	@Override
	public String register(String receptionPortURI, RegistrationClass rc) throws AlreadyRegisteredException {
		String res = super.register(receptionPortURI, rc);
		this.localClientURIs.add(receptionPortURI);
		this.propagate(new RegistrationGossipMessage(this.brokerId, RegistrationGossipMessage.Kind.REGISTER,
				receptionPortURI, rc));
		return res;
	}

	@Override
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws UnknownIdentifierException, AlreadyRegisteredException {
		String res = super.modifyServiceClass(receptionPortURI, rc);
		this.propagate(new RegistrationGossipMessage(this.brokerId, RegistrationGossipMessage.Kind.MODIFY_SERVICE_CLASS,
				receptionPortURI, rc));
		return res;
	}

	@Override
	public void unregister(String receptionPortURI) throws UnknownIdentifierException {
		List<Channel> createdChannels = new ArrayList<Channel>();
		for (Channel c : this.channels.values()) {
			if (receptionPortURI.equals(c.creatorReceptionPortURI)) {
				createdChannels.add(c);
			}
		}
		super.unregister(receptionPortURI);
		this.localClientURIs.remove(receptionPortURI);
		for (Channel c : createdChannels) {
			this.propagate(new ChannelGossipMessage(this.brokerId, Kind.DESTROY_NOW, receptionPortURI, c.name,
					c.authorisedUsersRegularExpression));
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
		if (messages == null) {
			return;
		}
		for (MessageI m : messages) {
			this.publish(publisherReceptionPortURI, channel, m);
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
		if (messages == null) {
			return;
		}
		for (MessageI m : messages) {
			this.asyncPublishAndNotify(publisherReceptionPortURI, channel, m, abnormalNotificationInboundPortURI);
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

			List<GossipMessageI> buffer = this.outboxBuffers.computeIfAbsent(neighbourURI,
					k -> Collections.synchronizedList(new ArrayList<GossipMessageI>()));

			buffer.add(message.copyWithNewEmitterURI(this.brokerId));

			if (buffer.size() >= BUFFER_LIMIT) {
				this.runTask(this.flushExecutorIndex, o -> ((DistributedBroker) o).flushBuffer(neighbourURI));
			}
		}
	}

	protected void flushBuffer(String neighbourURI) {
		List<GossipMessageI> buffer = this.outboxBuffers.get(neighbourURI);
		if (buffer == null || buffer.isEmpty()) {
			return;
		}

		GossipMessageI[] packet;
		synchronized (buffer) {
			if (buffer.isEmpty()) {
				return;
			}
			packet = buffer.toArray(new GossipMessageI[0]);
			buffer.clear();
		}

		GossipSenderOutboundPort port = this.gossipOutboundPorts.get(neighbourURI);
		if (port == null) {
			restoreBufferedMessages(neighbourURI, packet);
			return;
		}

		try {
			if (!port.connected()) {
				restoreBufferedMessages(neighbourURI, packet);
				return;
			}
			port.send(packet);
			this.lastFlushFailureLogTimes.remove(neighbourURI);
		} catch (Exception e) {
			restoreBufferedMessages(neighbourURI, packet);
			this.traceFlushFailure(neighbourURI, e);
		}
	}

	protected void restoreBufferedMessages(String neighbourURI, GossipMessageI[] packet) {
		List<GossipMessageI> buffer = this.outboxBuffers.computeIfAbsent(neighbourURI,
				k -> Collections.synchronizedList(new ArrayList<GossipMessageI>()));
		synchronized (buffer) {
			for (int i = 0; i < packet.length; i++) {
				buffer.add(packet[i]);
			}
		}
	}

	protected void traceFlushFailure(String neighbourURI, Exception e) {
		long now = System.currentTimeMillis();
		Long previous = this.lastFlushFailureLogTimes.put(neighbourURI, now);
		if (previous == null || now - previous.longValue() >= GOSSIP_ERROR_LOG_COOLDOWN_MS) {
			this.traceMessage("Batch send failed to " + neighbourURI + ": "
					+ e.getClass().getSimpleName() + "");
		}
	}

	protected void cleanupSeenMessages() {
		Instant limit = Instant.now().minus(SEEN_RETENTION);
		this.seenGossipMessages.entrySet().removeIf(e -> e.getValue().isBefore(limit));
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
		List<GossipMessageI> toForward = new ArrayList<GossipMessageI>();
		for (GossipMessageI gm : fromSender) {
			if (!(gm instanceof AbstractDistributedGossipMessage)) {
				continue;
			}
			AbstractDistributedGossipMessage m = (AbstractDistributedGossipMessage) gm;
			Instant previous = this.seenGossipMessages.putIfAbsent(m.gossipMessageURI(), m.timestamp());
			if (previous != null) {
				continue;
			}
			m.accept(this);
			toForward.add(m);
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
			ClientInfo ci = this.registeredClients.get(gm.clientReceptionURI);
			if (ci == null) {
				this.registeredClients.put(gm.clientReceptionURI,
						new ClientInfo(gm.clientReceptionURI, gm.registrationClass, null));
				this.createdChannelCounts.putIfAbsent(gm.clientReceptionURI, new AtomicInteger(0));
			} else {
				ci.rc = gm.registrationClass;
			}
			break;
		case UNREGISTER:
			this.registeredClients.remove(gm.clientReceptionURI);
			this.createdChannelCounts.remove(gm.clientReceptionURI);
			for (Channel c : this.channels.values()) {
				c.subscriptions.remove(gm.clientReceptionURI);
			}
			break;
		default:
			throw new RuntimeException("service[applyRegistrationGossip] kind du message n'est pas reconnu " + gm.kind);
		}
	}

	public void dispatchGossipMessage(ChannelGossipMessage gm) {
		switch (gm.kind) {
		case CREATE:
			Channel fresh = new Channel(gm.channel, gm.creatorReceptionURI, gm.authorisedUsers);
			Channel previous = this.channels.putIfAbsent(gm.channel, fresh);
			if (previous == null) {
				this.createdChannelCounts.computeIfAbsent(gm.creatorReceptionURI, k -> new AtomicInteger(0))
						.incrementAndGet();
			}
			break;
		case MODIFY_AUTHORISED_USERS:
			this.channels.compute(gm.channel, (key, c) -> {
				c.setAuthorisedUsers(gm.authorisedUsers);
				return c;
			});
			break;
		case DESTROY:
			this.channels.compute(gm.channel, (key, c) -> {
				c.acceptingPublications = false;
				c.destroyWhenEmpty = true;
				return c;
			});
			this.cleanupIfDrained(gm.channel);
			break;
		case DESTROY_NOW:
			this.forceDestroyChannelLocally(gm.channel);
			this.purgeQueuesForChannel(gm.channel);
			break;
		default:
			throw new RuntimeException("service[applyChannelGossip] kind du message n'est pas reconnu " + gm.kind);
		}
	}

	public void dispatchGossipMessage(PublicationGossipMessage gm) {
		this.channels.compute(gm.channel, (key, c) -> {
			if (!c.acceptingPublications) {
				return c;
			}
			c.pendingMessages.incrementAndGet();
			this.receptionQueue.offer(new PublishEnvelope(gm.publisherReceptionPortURI, gm.channel, gm.message, null));
			this.traceMessage("[DBROKER " + this.brokerId + "] gossiped publication channel=" + gm.channel + " from=" + gm.publisherReceptionPortURI + "");
			return c;
		});
	}
}
