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
/**
 * The class <code>DistributedBroker</code> implements one component of the CPS publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
 *
 * <p><strong>Implementation Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no implementation invariant.
 * </pre>
 *
 * <p><strong>Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no invariant.
 * </pre>
 */
@RequiredInterfaces(required = { ReceivingCI.class, GossipSenderCI.class, AbnormalTerminationNotificationCI.class })
public class DistributedBroker extends Broker implements GossipImplementationI {
	/**
	 * Retention delay after which remembered gossip identifiers may expire.
	 */
	protected static final Duration SEEN_RETENTION = Duration.ofMinutes(10);
	/**
	 * Maximum number of gossip messages batched before a forced flush.
	 */
	protected static final int BUFFER_LIMIT = 10;
	/**
	 * Period in milliseconds between scheduled gossip buffer flushes.
	 */
	protected static final long FLUSH_PERIOD_MS = 100L;
	/**
	 * Minimum delay between repeated logs for the same flush failure.
	 */
	protected static final long FAILURE_LOG_COOLDOWN_MS = 5000L;

	/**
	 * Logical identifiers of brokers directly connected to this broker.
	 */
	protected final String[] neighbourBrokerIds;
	/**
	 * Outbound gossip ports indexed by neighbour broker identifier.
	 */
	protected final Map<String, GossipSenderOutboundPort> gossipOutboundPorts;
	/**
	 * Reception URIs of clients physically registered on this broker.
	 */
	protected final Set<String> localClientURIs;
	/**
	 * Deduplication table mapping gossip message URIs to first-seen instants.
	 */
	protected final ConcurrentHashMap<String, Instant> seenGossipMessages;
	/**
	 * Component executor used to process incoming gossip messages.
	 */
	protected final int gossipExecutorIndex;
	/**
	 * Inbound port receiving gossip messages from neighbouring brokers.
	 */
	protected final GossipReceiverInboundPort gossipInboundPort;
	/**
	 * Pending gossip messages grouped by target neighbour before batching.
	 */
	protected final ConcurrentHashMap<String, ConcurrentLinkedQueue<GossipMessageI>> outboxBuffers;
	/**
	 * Schedulable executor used to flush gossip buffers periodically.
	 */
	protected final int flushExecutorIndex;
	/**
	 * Last failure-log timestamp per neighbour for trace throttling.
	 */
	protected final ConcurrentHashMap<String, Long> lastFlushFailureLogs;

	/**
	 * Create an instance of <code>DistributedBroker</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code brokerId != null && !brokerId.isEmpty()}
	 * pre	{@code neighbourBrokerIds != null}
	 * pre	{@code stdChannelQuota >= 0}
	 * pre	{@code premiumChannelQuota >= 0}
	 * pre	{@code publishThreads > 0}
	 * pre	{@code filterThreads > 0}
	 * pre	{@code receiveThreads > 0}
	 * post	{@code this.gossipOutboundPorts != null}
	 * post	{@code this.seenGossipMessages != null}
	 * post	{@code this.outboxBuffers != null}
	 * post	{@code this.lastFlushFailureLogs != null}
	 * post	{@code this.out != null}
	 * </pre>
	 *
	 * @param brokerId	the broker id used by this operation.
	 * @param neighbourBrokerIds	the neighbour broker ids used by this operation.
	 * @param stdChannelQuota	the std channel quota used by this operation.
	 * @param premiumChannelQuota	the premium channel quota used by this operation.
	 * @param publishThreads	the publish threads used by this operation.
	 * @param filterThreads	the filter threads used by this operation.
	 * @param receiveThreads	the receive threads used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>start</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code isStarted()}
	 * </pre>
	 *
	 * @throws ComponentStartException	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>finalise</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// component ports are disconnected.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public synchronized void finalise() throws Exception {
		this.traceMessage("Finalising: flushing remaining gossip messages...\n");
		this.flushAllBuffers();
		for (GossipSenderOutboundPort out : this.gossipOutboundPorts.values()) {
			this.safeDisconnect(out);
		}
		super.finalise();
	}

	/**
	 * Implementation of the inherited <code>shutdown</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// component resources are released.
	 * </pre>
	 *
	 * @throws fr.sorbonne_u.components.exceptions.ComponentShutdownException	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>register</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code rc != null}
	 * post	{@code registered(receptionPortURI)}
	 * post	{@code return != null && !return.isEmpty()}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 * @throws AlreadyRegisteredException	if the operation cannot be completed.
	 */
	@Override
	public String register(String receptionPortURI, RegistrationClass rc) throws AlreadyRegisteredException {
		String result = super.register(receptionPortURI, rc);
		this.localClientURIs.add(receptionPortURI);
		this.propagate(new RegistrationGossipMessage(this.brokerId, RegistrationGossipMessage.Kind.REGISTER,
				receptionPortURI, rc));
		return result;
	}

	/**
	 * Implementation of the inherited <code>modifyServiceClass</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code rc != null}
	 * post	{@code registered(receptionPortURI, rc)}
	 * post	{@code return != null && !return.isEmpty()}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws AlreadyRegisteredException	if the operation cannot be completed.
	 */
	@Override
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws UnknownIdentifierException, AlreadyRegisteredException {
		String result = super.modifyServiceClass(receptionPortURI, rc);
		this.propagate(new RegistrationGossipMessage(this.brokerId, RegistrationGossipMessage.Kind.MODIFY_SERVICE_CLASS,
				receptionPortURI, rc));
		return result;
	}

	/**
	 * Implementation of the inherited <code>unregister</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * post	{@code !registered(receptionPortURI)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>createChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code authorisedUsers != null && !authorisedUsers.isEmpty()}
	 * post	{@code channelExist(channel)}
	 * post	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws AlreadyExistingChannelException	if the operation cannot be completed.
	 * @throws ChannelQuotaExceededException	if the operation cannot be completed.
	 */
	@Override
	public void createChannel(String receptionPortURI, String channel, String authorisedUsers)
			throws UnknownIdentifierException, AlreadyExistingChannelException, ChannelQuotaExceededException {
		super.createChannel(receptionPortURI, channel, authorisedUsers);
		this.propagate(
				new ChannelGossipMessage(this.brokerId, Kind.CREATE, receptionPortURI, channel, authorisedUsers));
	}

	/**
	 * Implementation of the inherited <code>modifyAuthorisedUsers</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code authorisedUsers != null && !authorisedUsers.isEmpty()}
	 * pre	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * post	the channel authorisation expression is updated.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	@Override
	public void modifyAuthorisedUsers(String receptionPortURI, String channel, String authorisedUsers)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.modifyAuthorisedUsers(receptionPortURI, channel, authorisedUsers);
		this.propagate(new ChannelGossipMessage(this.brokerId, Kind.MODIFY_AUTHORISED_USERS, receptionPortURI, channel,
				authorisedUsers));
	}

	/**
	 * Implementation of the inherited <code>destroyChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * post	{@code !isAcceptingPublications(channel) || !channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	@Override
	public void destroyChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.destroyChannel(receptionPortURI, channel);
		this.propagate(new ChannelGossipMessage(this.brokerId, Kind.DESTROY, receptionPortURI, channel, null));
	}

	/**
	 * Implementation of the inherited <code>destroyChannelNow</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * post	{@code !channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	@Override
	public void destroyChannelNow(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.destroyChannelNow(receptionPortURI, channel);
		this.propagate(new ChannelGossipMessage(this.brokerId, Kind.DESTROY_NOW, receptionPortURI, channel, null));
	}

	/**
	 * Implementation of the inherited <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code publisherReceptionPortURI != null && !publisherReceptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * pre	{@code registered(publisherReceptionPortURI)}
	 * pre	{@code channelExist(channel)}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param publisherReceptionPortURI	the publisher reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	@Override
	public void publish(String publisherReceptionPortURI, String channel, MessageI message)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.publish(publisherReceptionPortURI, channel, message);
		this.propagate(new PublicationGossipMessage(this.brokerId, publisherReceptionPortURI, channel, message));
	}

	/**
	 * Implementation of the inherited <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code publisherReceptionPortURI != null && !publisherReceptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * pre	{@code registered(publisherReceptionPortURI)}
	 * pre	{@code channelExist(channel)}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param publisherReceptionPortURI	the publisher reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code publisherReceptionPortURI != null && !publisherReceptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * pre	{@code abnormalNotificationInboundPortURI != null && !abnormalNotificationInboundPortURI.isEmpty()}
	 * pre	{@code registered(publisherReceptionPortURI)}
	 * pre	{@code channelExist(channel)}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param publisherReceptionPortURI	the publisher reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @param abnormalNotificationInboundPortURI	the abnormal notification inbound port uri used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	@Override
	public void asyncPublishAndNotify(String publisherReceptionPortURI, String channel, MessageI message,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		super.asyncPublishAndNotify(publisherReceptionPortURI, channel, message, abnormalNotificationInboundPortURI);
		this.propagate(new PublicationGossipMessage(this.brokerId, publisherReceptionPortURI, channel, message));
	}

	/**
	 * Implementation of the inherited <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code publisherReceptionPortURI != null && !publisherReceptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * pre	{@code abnormalNotificationInboundPortURI != null && !abnormalNotificationInboundPortURI.isEmpty()}
	 * pre	{@code registered(publisherReceptionPortURI)}
	 * pre	{@code channelExist(channel)}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param publisherReceptionPortURI	the publisher reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @param abnormalNotificationInboundPortURI	the abnormal notification inbound port uri used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>propagate</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code message != null}
	 * post	the gossip message is scheduled for transmission to eligible neighbours.
	 * </pre>
	 *
	 * @param message	the message used by this operation.
	 */
	protected void propagate(AbstractDistributedGossipMessage message) {
		this.seenGossipMessages.put(message.gossipMessageURI(), message.timestamp());
		this.cleanupSeenMessages();
		this.sendToNeighbours(message, null);
	}

	/**
	 * Execute the <code>sendToNeighbours</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code message != null}
	 * pre	{@code neighbourToSkip != null}
	 * post	the gossip message is scheduled for transmission to eligible neighbours.
	 * </pre>
	 *
	 * @param message	the message used by this operation.
	 * @param neighbourToSkip	the neighbour to skip used by this operation.
	 */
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

	/**
	 * Execute the <code>flushAllBuffers</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	each neighbour outbox has been considered for flushing.
	 * </pre>
	 *
	 */
	protected void flushAllBuffers() {
		for (String neighbourURI : this.outboxBuffers.keySet()) {
			this.flushBuffer(neighbourURI);
		}
	}

	/**
	 * Execute the <code>flushBuffer</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code neighbourURI != null && !neighbourURI.isEmpty()}
	 * post	the selected neighbour outbox has been flushed or restored unchanged on failure.
	 * </pre>
	 *
	 * @param neighbourURI	the neighbour uri used by this operation.
	 */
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

	/**
	 * Execute the <code>traceFlushFailure</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code neighbourURI != null && !neighbourURI.isEmpty()}
	 * post	a failure trace is emitted only when the cooldown allows it.
	 * </pre>
	 *
	 * @param neighbourURI	the neighbour uri used by this operation.
	 */
	protected void traceFlushFailure(String neighbourURI) {
		long now = System.currentTimeMillis();
		Long previous = this.lastFlushFailureLogs.putIfAbsent(neighbourURI, now);
		if (previous == null || now - previous.longValue() >= FAILURE_LOG_COOLDOWN_MS) {
			this.lastFlushFailureLogs.put(neighbourURI, now);
			this.traceMessage("Batch send failed to " + neighbourURI + "\n");
		}
	}

	/**
	 * Execute the <code>cleanupSeenMessages</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	expired gossip identifiers are removed from the seen-message cache.
	 * </pre>
	 *
	 */
	protected void cleanupSeenMessages() {
		Instant limit = Instant.now().minus(SEEN_RETENTION);
		this.seenGossipMessages.entrySet().removeIf(entry -> entry.getValue().isBefore(limit));
	}

	/**
	 * Implementation of the inherited <code>receive</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code gossipMessages != null}
	 * pre	{@code java.util.stream.Stream.of(gossipMessages).allMatch(e -> e != null)}
	 * post	the received message is submitted to the local receiver logic.
	 * </pre>
	 *
	 * @param gossipMessages	the gossip messages used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void receive(GossipMessageI[] gossipMessages) throws Exception {
		this.update(gossipMessages);
	}

	/**
	 * Implementation of the inherited <code>update</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code fromSender != null}
	 * pre	{@code java.util.stream.Stream.of(fromSender).allMatch(e -> e != null)}
	 * post	the gossip update is applied to the local broker state when it is new.
	 * </pre>
	 *
	 * @param fromSender	the from sender used by this operation.
	 */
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

	/**
	 * Execute the <code>dispatchGossipMessage</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code gm != null}
	 * post	the gossip update is applied to the local broker state when it is new.
	 * </pre>
	 *
	 * @param gm	the gm used by this operation.
	 */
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

	/**
	 * Execute the <code>dispatchGossipMessage</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code gm != null}
	 * post	the gossip update is applied to the local broker state when it is new.
	 * </pre>
	 *
	 * @param gm	the gm used by this operation.
	 */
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

	/**
	 * Execute the <code>dispatchGossipMessage</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code gm != null}
	 * post	the gossip update is applied to the local broker state when it is new.
	 * </pre>
	 *
	 * @param gm	the gm used by this operation.
	 */
	public void dispatchGossipMessage(PublicationGossipMessage gm) {
		this.enqueueRemotePublicationIfChannelOpen(gm.publisherReceptionPortURI, gm.channel, gm.message);
	}

	/**
	 * Execute the <code>safeDisconnect</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code out != null}
	 * post	{@code true}	// the operation is idempotent.
	 * </pre>
	 *
	 * @param out	the out used by this operation.
	 */
	protected void safeDisconnect(GossipSenderOutboundPort out) {
		try {
			if (out != null && out.connected()) {
				this.doPortDisconnection(out.getPortURI());
			}
		} catch (Exception ignored) {
		}
	}

	/**
	 * Execute the <code>safeUnpublish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code in != null}
	 * post	{@code true}	// the operation is idempotent.
	 * </pre>
	 *
	 * @param in	the in used by this operation.
	 */
	protected void safeUnpublish(GossipReceiverInboundPort in) {
		try {
			if (in != null && in.isPublished()) {
				in.unpublishPort();
			}
		} catch (Exception ignored) {
		}
	}

	/**
	 * Execute the <code>safeUnpublish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code out != null}
	 * post	{@code true}	// the operation is idempotent.
	 * </pre>
	 *
	 * @param out	the out used by this operation.
	 */
	protected void safeUnpublish(GossipSenderOutboundPort out) {
		try {
			if (out != null && out.isPublished()) {
				out.unpublishPort();
			}
		} catch (Exception ignored) {
		}
	}

	/**
	 * Execute the <code>safeDestroy</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code out != null}
	 * post	{@code true}	// the operation is idempotent.
	 * </pre>
	 *
	 * @param out	the out used by this operation.
	 */
	protected void safeDestroy(GossipSenderOutboundPort out) {
		try {
			if (out != null) {
				out.destroyPort();
			}
		} catch (Exception ignored) {
		}
	}
}
