package fr.sorbonne_u.cps.pubsub.system.broker;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentStartException;
import fr.sorbonne_u.components.tasks_management.connection.AbnormalTerminationNotificationOutboundPort;
import fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationCI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;

@OfferedInterfaces(offered = { RegistrationCI.class, PublishingCI.class, PrivilegedClientCI.class })
@RequiredInterfaces(required = { ReceivingCI.class, AbnormalTerminationNotificationCI.class })
public class Broker extends AbstractComponent {
	public static final int NB_DEFAULT_CHANNELS = 5;
	public static final String BROKER_REG_URI = "broker_registration_inbound_port_uri";
	public static final String BROKER_PUB_URI = "broker_publishing_inbound_port_uri";
	public static final String BROKER_PRIV_URI = "broker_privileged_inbound_port_uri";

	public static final String POOL_ACCEPT_URI = "accepting_pool";
	public static final String POOL_PUBLISH_URI = "publishing_pool";
	public static final String POOL_FILTER_URI = "filters_pool";
	public static final String POOL_RECEIVE_URI = "receiving_pool";

	protected static final int DEFAULT_STANDARD_QUOTA = 5;
	protected static final int DEFAULT_PREMIUM_QUOTA = 10;
	protected static final int DEFAULT_ACCEPT_THREADS = 2;
	protected static final int DEFAULT_PUBLISH_THREADS = 2;
	protected static final int DEFAULT_FILTER_THREADS = 4;
	protected static final int DEFAULT_RECEIVE_THREADS = 6;

	public static String publishingPortURI() {
		return BROKER_PUB_URI;
	}

	public static String registrationPortURI() {
		return BROKER_REG_URI;
	}

	public static String privilegedPortURI() {
		return BROKER_PRIV_URI;
	}

	protected static final class PublishEnvelope {
		final String publisherReceptionPortURI;
		final String channel;
		final MessageI message;
		final String abnormalNotificationInboundPortURI;

		PublishEnvelope(String publisherReceptionPortURI, String channel, MessageI message,
				String abnormalNotificationInboundPortURI) {
			this.publisherReceptionPortURI = publisherReceptionPortURI;
			this.channel = channel;
			this.message = message;
			this.abnormalNotificationInboundPortURI = abnormalNotificationInboundPortURI;
		}
	}

	protected static final class DeliveryEnvelope {
		final String channel;
		final MessageI message;
		final BrokerOutBoundPort recipient;
		final boolean completionMarker;

		private DeliveryEnvelope(String channel, MessageI message, BrokerOutBoundPort recipient,
				boolean completionMarker) {
			this.channel = channel;
			this.message = message;
			this.recipient = recipient;
			this.completionMarker = completionMarker;
		}

		static DeliveryEnvelope delivery(String channel, MessageI message, BrokerOutBoundPort recipient) {
			return new DeliveryEnvelope(channel, message, recipient, false);
		}

		static DeliveryEnvelope completion(String channel) {
			return new DeliveryEnvelope(channel, null, null, true);
		}
	}

	protected static final class ClientInfo {
		private final String receivingInboundURI;
		private volatile RegistrationClass registrationClass;
		private final BrokerOutBoundPort outboundPort;
		private final AtomicInteger createdChannelCount;

		ClientInfo(String receivingInboundURI, RegistrationClass registrationClass, BrokerOutBoundPort outboundPort) {
			this.receivingInboundURI = receivingInboundURI;
			this.registrationClass = registrationClass;
			this.outboundPort = outboundPort;
			this.createdChannelCount = new AtomicInteger(0);
		}

		String getReceivingInboundURI() {
			return this.receivingInboundURI;
		}

		RegistrationClass getRegistrationClass() {
			return this.registrationClass;
		}

		void setRegistrationClass(RegistrationClass registrationClass) {
			this.registrationClass = registrationClass;
		}

		BrokerOutBoundPort getOutboundPort() {
			return this.outboundPort;
		}

		int getCreatedChannelCount() {
			return this.createdChannelCount.get();
		}

		boolean tryIncrementCreatedChannelCount(int quota) {
			while (true) {
				int current = this.createdChannelCount.get();
				if (quota > 0 && current >= quota) {
					return false;
				}
				if (this.createdChannelCount.compareAndSet(current, current + 1)) {
					return true;
				}
			}
		}

		void decrementCreatedChannelCount() {
			this.createdChannelCount.updateAndGet(current -> current > 0 ? current - 1 : 0);
		}
	}

	protected static final class SubscriptionInfo {
		private final ClientInfo client;
		private volatile MessageFilterI filter;

		SubscriptionInfo(ClientInfo client, MessageFilterI filter) {
			this.client = client;
			this.filter = filter;
		}

		ClientInfo getClient() {
			return this.client;
		}

		MessageFilterI getFilter() {
			return this.filter;
		}

		boolean updateFilter(MessageFilterI newFilter) {
			boolean changed = this.filter != newFilter;
			this.filter = newFilter;
			return changed;
		}
	}

	protected static final class Channel {
		private final String name;
		private final String creatorReceptionPortURI;
		private final ConcurrentHashMap<String, SubscriptionInfo> subscriptions;
		private final AtomicInteger pendingMessages;
		private volatile String authorisedUsersRegularExpression;
		private volatile Pattern authorisedUsersPattern;
		private volatile boolean acceptingPublications;
		private volatile boolean destroyWhenEmpty;

		Channel(String name, String creatorReceptionPortURI, String authorisedUsersRegularExpression) {
			this.name = name;
			this.creatorReceptionPortURI = creatorReceptionPortURI;
			this.subscriptions = new ConcurrentHashMap<String, SubscriptionInfo>();
			this.pendingMessages = new AtomicInteger(0);
			this.acceptingPublications = true;
			this.destroyWhenEmpty = false;
			this.setAuthorisedUsers(authorisedUsersRegularExpression);
		}

		public String getName() {
			return this.name;
		}

		String getCreatorReceptionPortURI() {
			return this.creatorReceptionPortURI;
		}

		public String getAuthorisedUsersRegularExpression() {
			return this.authorisedUsersRegularExpression;
		}

		boolean isAcceptingPublications() {
			return this.acceptingPublications;
		}

		boolean isDestroyWhenEmpty() {
			return this.destroyWhenEmpty;
		}

		void stopAcceptingAndDestroyWhenDrained() {
			this.acceptingPublications = false;
			this.destroyWhenEmpty = true;
		}

		void setAuthorisedUsers(String regex) {
			this.authorisedUsersRegularExpression = (regex == null || regex.isEmpty()) ? ".*" : regex;
			this.authorisedUsersPattern = Pattern.compile(this.authorisedUsersRegularExpression);
		}

		boolean isAuthorised(String receptionPortURI) {
			if (this.creatorReceptionPortURI == null) {
				return true;
			}
			return this.authorisedUsersPattern.matcher(receptionPortURI).matches();
		}

		Collection<SubscriptionInfo> subscriptionsView() {
			return this.subscriptions.values();
		}

		boolean hasSubscription(String receptionPortURI) {
			return this.subscriptions.containsKey(receptionPortURI);
		}

		void subscribe(ClientInfo client, MessageFilterI filter) {
			this.subscriptions.put(client.getReceivingInboundURI(), new SubscriptionInfo(client, filter));
		}

		boolean unsubscribe(String receptionPortURI) {
			return this.subscriptions.remove(receptionPortURI) != null;
		}

		SubscriptionInfo getSubscription(String receptionPortURI) {
			return this.subscriptions.get(receptionPortURI);
		}

		void removeSubscriptionSilently(String receptionPortURI) {
			this.subscriptions.remove(receptionPortURI);
		}

		void clearSubscriptions() {
			this.subscriptions.clear();
		}

		int incrementPendingMessages() {
			return this.pendingMessages.incrementAndGet();
		}

		int decrementPendingMessages() {
			return this.pendingMessages.decrementAndGet();
		}

		int getPendingMessages() {
			return this.pendingMessages.get();
		}
	}

	protected final String brokerId;
	protected final String registrationInboundURI;
	protected final String publishingInboundURI;
	protected final String privilegedInboundURI;

	protected final int standardChannelQuota;
	protected final int premiumChannelQuota;
	protected final int acceptWorkerCount;
	protected final int publishWorkerCount;
	protected final int filterWorkerCount;
	protected final int receiveWorkerCount;

	protected final ConcurrentHashMap<String, ClientInfo> registeredClients;
	protected final ConcurrentHashMap<String, Channel> channels;

	protected final BlockingQueue<PublishEnvelope> receptionQueue;
	protected final BlockingQueue<PublishEnvelope> filteringQueue;
	protected final BlockingQueue<DeliveryEnvelope> deliveryQueue;

	protected final int acceptExecutorIndex;
	protected final int publishExecutorIndex;
	protected final int filterExecutorIndex;
	protected final int receiveExecutorIndex;
	protected final ForkJoinPool filterParallelExecutor;
	protected volatile boolean running;
	protected volatile boolean acceptingInboundPublications;

	protected final BrokerInBoundPort registrationIn;
	protected final BrokerPublishingInboundPort publishingIn;
	protected final BrokerPrivilegedInboundPort privilegedIn;
	protected final AbnormalTerminationNotificationOutboundPort notificationPort;

	protected Broker() throws Exception {
		this("broker", BROKER_REG_URI, BROKER_PUB_URI, BROKER_PRIV_URI, DEFAULT_STANDARD_QUOTA, DEFAULT_PREMIUM_QUOTA,
				DEFAULT_PUBLISH_THREADS, DEFAULT_FILTER_THREADS, DEFAULT_RECEIVE_THREADS);
	}

	protected Broker(int stdChannelQuota, int premiumChannelQuota) throws Exception {
		this("broker", BROKER_REG_URI, BROKER_PUB_URI, BROKER_PRIV_URI, stdChannelQuota, premiumChannelQuota,
				DEFAULT_PUBLISH_THREADS, DEFAULT_FILTER_THREADS, DEFAULT_RECEIVE_THREADS);
	}

	protected Broker(int stdChannelQuota, int premiumChannelQuota, int publishThreads, int filterThreads,
			int receiveThreads) throws Exception {
		this("broker", BROKER_REG_URI, BROKER_PUB_URI, BROKER_PRIV_URI, stdChannelQuota, premiumChannelQuota,
				publishThreads, filterThreads, receiveThreads);
	}

	protected Broker(String brokerId, String registrationInboundURI, String publishingInboundURI,
			String privilegedInboundURI, int stdChannelQuota, int premiumChannelQuota, int publishThreads,
			int filterThreads, int receiveThreads) throws Exception {
		super(2, 2);

		this.brokerId = brokerId;
		this.registrationInboundURI = registrationInboundURI;
		this.publishingInboundURI = publishingInboundURI;
		this.privilegedInboundURI = privilegedInboundURI;
		this.standardChannelQuota = stdChannelQuota;
		this.premiumChannelQuota = premiumChannelQuota;
		this.acceptWorkerCount = DEFAULT_ACCEPT_THREADS;
		this.publishWorkerCount = publishThreads;
		this.filterWorkerCount = filterThreads;
		this.receiveWorkerCount = receiveThreads;

		this.registeredClients = new ConcurrentHashMap<String, ClientInfo>();
		this.channels = new ConcurrentHashMap<String, Channel>();

		this.receptionQueue = new LinkedBlockingQueue<PublishEnvelope>();
		this.filteringQueue = new LinkedBlockingQueue<PublishEnvelope>();
		this.deliveryQueue = new LinkedBlockingQueue<DeliveryEnvelope>();

		this.createNewExecutorService(POOL_ACCEPT_URI + "-" + brokerId, this.acceptWorkerCount, false);
		this.createNewExecutorService(POOL_PUBLISH_URI + "-" + brokerId, publishThreads, false);
		this.createNewExecutorService(POOL_FILTER_URI + "-" + brokerId, filterThreads, false);
		this.createNewExecutorService(POOL_RECEIVE_URI + "-" + brokerId, receiveThreads, false);
		this.acceptExecutorIndex = this.getExecutorServiceIndex(POOL_ACCEPT_URI + "-" + brokerId);
		this.publishExecutorIndex = this.getExecutorServiceIndex(POOL_PUBLISH_URI + "-" + brokerId);
		this.filterExecutorIndex = this.getExecutorServiceIndex(POOL_FILTER_URI + "-" + brokerId);
		this.receiveExecutorIndex = this.getExecutorServiceIndex(POOL_RECEIVE_URI + "-" + brokerId);

		this.filterParallelExecutor = new ForkJoinPool(Math.max(1, filterThreads));

		for (int i = 0; i < NB_DEFAULT_CHANNELS; i++) {
			String name = "channel" + i;
			this.channels.put(name, new Channel(name, null, ".*"));
		}

		this.notificationPort = new AbnormalTerminationNotificationOutboundPort(this);
		this.notificationPort.publishPort();

		this.registrationIn = new BrokerInBoundPort(this.registrationInboundURI, this);
		this.registrationIn.publishPort();

		this.publishingIn = new BrokerPublishingInboundPort(this.publishingInboundURI, this.acceptExecutorIndex, this,
				this.notificationPort);
		this.publishingIn.publishPort();

		this.privilegedIn = new BrokerPrivilegedInboundPort(this.privilegedInboundURI, this.acceptExecutorIndex, this,
				this.notificationPort);
		this.privilegedIn.publishPort();

		this.getTracer().setTitle(this.getClass().getSimpleName() + "<" + brokerId + ">");
		this.getTracer().setRelativePosition(1, 0);
		this.toggleTracing();
		this.traceMessage("Broker started. id=" + brokerId + " Reg=" + this.registrationInboundURI + " Pub="
				+ this.publishingInboundURI + " Priv=" + this.privilegedInboundURI + "\n");
	}

	@Override
	public synchronized void start() throws ComponentStartException {
		super.start();
		this.running = true;
		this.acceptingInboundPublications = true;
		try {
			for (int i = 0; i < this.publishWorkerCount; i++) {
				this.runTask(this.publishExecutorIndex, o -> ((Broker) o).receptionWorkerLoop());
			}
			for (int i = 0; i < this.filterWorkerCount; i++) {
				this.runTask(this.filterExecutorIndex, o -> ((Broker) o).filteringWorkerLoop());
			}
			for (int i = 0; i < this.receiveWorkerCount; i++) {
				this.runTask(this.receiveExecutorIndex, o -> ((Broker) o).deliveryWorkerLoop());
			}
		} catch (Exception e) {
			throw new ComponentStartException(e);
		}
	}

	protected int quotaFor(RegistrationClass rc) {
		switch (rc) {
		case STANDARD:
			return this.standardChannelQuota;
		case PREMIUM:
			return this.premiumChannelQuota;
		default:
			return 0;
		}
	}

	public boolean registered(String receptionPortURI) {
		return this.registeredClients.containsKey(receptionPortURI);
	}

	public boolean registered(String receptionPortURI, RegistrationClass rc) throws UnknownIdentifierException {
		ClientInfo client = this.getRegisteredClient(receptionPortURI);
		return client.getRegistrationClass() == rc;
	}

	public String register(String receptionPortURI, RegistrationClass rc) throws AlreadyRegisteredException {
		if (receptionPortURI == null || receptionPortURI.isEmpty()) {
			throw new IllegalArgumentException("receptionPortURI must not be null or empty");
		}

		BrokerOutBoundPort outboundPort = null;
		try {
			outboundPort = new BrokerOutBoundPort(AbstractPort.generatePortURI(), this);
			outboundPort.publishPort();
			this.doPortConnection(outboundPort.getPortURI(), receptionPortURI,
					ReceivingConnector.class.getCanonicalName());

			ClientInfo newClient = new ClientInfo(receptionPortURI, rc, outboundPort);
			ClientInfo existing = this.registeredClients.putIfAbsent(receptionPortURI, newClient);
			if (existing != null) {
				this.cleanupPort(outboundPort);
				throw new AlreadyRegisteredException(receptionPortURI);
			}

			this.traceMessage("Registered: " + receptionPortURI + " (" + rc + ")\n");
			return rc == RegistrationClass.FREE ? this.publishingInboundURI : this.privilegedInboundURI;
		} catch (AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			if (outboundPort != null) {
				this.cleanupPort(outboundPort);
			}
			throw new RuntimeException(e);
		}
	}

	protected void cleanupPort(BrokerOutBoundPort port) {
		try {
			if (port.connected()) {
				this.doPortDisconnection(port.getPortURI());
			}
		} catch (Exception ignore) {
		}
		try {
			if (port.isPublished()) {
				port.unpublishPort();
			}
		} catch (Exception ignore) {
		}
		try {
			port.destroyPort();
		} catch (Exception ignore) {
		}
	}

	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws UnknownIdentifierException, AlreadyRegisteredException {
		ClientInfo client = this.getRegisteredClient(receptionPortURI);
		if (client.getRegistrationClass() == rc) {
			throw new AlreadyRegisteredException(receptionPortURI);
		}
		client.setRegistrationClass(rc);
		return rc == RegistrationClass.FREE ? this.publishingInboundURI : this.privilegedInboundURI;
	}

	public void unregister(String receptionPortURI) throws UnknownIdentifierException {
		ClientInfo client = this.registeredClients.remove(receptionPortURI);
		if (client == null) {
			throw new UnknownIdentifierException(receptionPortURI);
		}

		this.removeSubscriptionFromAllChannels(receptionPortURI);

		List<String> ownedChannels = this.findChannelNamesCreatedBy(receptionPortURI);
		for (String channelName : ownedChannels) {
			this.forceDestroyChannelLocally(channelName);
			this.purgeQueuesForChannel(channelName);
		}

		this.cleanupPort(client.getOutboundPort());
	}

	public boolean channelExist(String channel) {
		return this.channels.containsKey(channel);
	}

	public boolean channelAuthorised(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		this.getRegisteredClient(receptionPortURI);
		return this.getChannel(channel).isAuthorised(receptionPortURI);
	}

	public boolean subscribed(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		this.getRegisteredClient(receptionPortURI);
		return this.getChannel(channel).hasSubscription(receptionPortURI);
	}

	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		ClientInfo client = this.getRegisteredClient(receptionPortURI);
		Channel targetChannel = this.getChannel(channel);
		this.ensureChannelOpenAndAuthorised(targetChannel, receptionPortURI);
		targetChannel.subscribe(client, filter);
	}

	public void unsubscribe(String receptionPortURI, String channel) throws UnknownIdentifierException,
			UnknownChannelException, UnauthorisedClientException, NotSubscribedChannelException {
		this.getRegisteredClient(receptionPortURI);
		Channel targetChannel = this.getChannel(channel);
		this.ensureAuthorised(targetChannel, receptionPortURI);
		if (!targetChannel.unsubscribe(receptionPortURI)) {
			throw new NotSubscribedChannelException(channel);
		}
		this.traceMessage("Unsubscribed: " + receptionPortURI + " (from channel => " + channel + ")\n");
	}

	public boolean modifyFilter(String receptionPortURI, String channel, MessageFilterI filter)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException,
			NotSubscribedChannelException {
		this.getRegisteredClient(receptionPortURI);
		Channel targetChannel = this.getChannel(channel);
		this.ensureAuthorised(targetChannel, receptionPortURI);
		SubscriptionInfo subscription = targetChannel.getSubscription(receptionPortURI);
		if (subscription == null) {
			throw new NotSubscribedChannelException(channel);
		}
		return subscription.updateFilter(filter);
	}

	public boolean hasCreatedChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		this.getRegisteredClient(receptionPortURI);
		return receptionPortURI.equals(this.getChannel(channel).getCreatorReceptionPortURI());
	}

	public boolean channelQuotaReached(String receptionPortURI) throws UnknownIdentifierException {
		ClientInfo client = this.getRegisteredClient(receptionPortURI);
		int quota = this.quotaFor(client.getRegistrationClass());
		if (quota <= 0) {
			return true;
		}
		return client.getCreatedChannelCount() >= quota;
	}

	public void createChannel(String receptionPortURI, String channel, String authorisedUsers)
			throws UnknownIdentifierException, AlreadyExistingChannelException, ChannelQuotaExceededException {
		ClientInfo client = this.getRegisteredClient(receptionPortURI);
		if (client.getRegistrationClass() == RegistrationClass.FREE) {
			throw new UnknownIdentifierException("FREE clients cannot create channels: " + receptionPortURI);
		}

		Channel freshChannel = new Channel(channel, receptionPortURI, authorisedUsers);
		Channel existingChannel = this.channels.putIfAbsent(channel, freshChannel);
		if (existingChannel != null) {
			throw new AlreadyExistingChannelException(channel);
		}

		int quota = this.quotaFor(client.getRegistrationClass());
		if (!client.tryIncrementCreatedChannelCount(quota)) {
			this.channels.remove(channel, freshChannel);
			throw new ChannelQuotaExceededException("quota exceeded for " + receptionPortURI + " ("
					+ client.getRegistrationClass() + "): " + client.getCreatedChannelCount() + "/" + quota);
		}
	}

	public boolean isAuthorisedUser(String channel, String uri) throws UnknownChannelException {
		return this.getChannel(channel).isAuthorised(uri);
	}

	public void modifyAuthorisedUsers(String receptionPortURI, String channel, String authorisedUsers)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.getRegisteredClient(receptionPortURI);
		Channel targetChannel = this.getChannel(channel);
		this.ensureChannelCreator(targetChannel, receptionPortURI);
		targetChannel.setAuthorisedUsers(authorisedUsers);
	}

	public void destroyChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		Channel targetChannel = this.getChannel(channel);
		this.checkChannelCreator(receptionPortURI, targetChannel);
		targetChannel.stopAcceptingAndDestroyWhenDrained();
		this.cleanupIfDrained(channel);
	}

	public void destroyChannelNow(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		Channel targetChannel = this.getChannel(channel);
		this.checkChannelCreator(receptionPortURI, targetChannel);
		targetChannel.stopAcceptingAndDestroyWhenDrained();
		this.forceDestroyChannelLocally(channel);
		this.purgeQueuesForChannel(channel);
	}

	protected void checkChannelCreator(String receptionPortURI, Channel channel)
			throws UnknownIdentifierException, UnauthorisedClientException {
		this.getRegisteredClient(receptionPortURI);
		this.ensureChannelCreator(channel, receptionPortURI);
	}

	public void publish(String publisherReceptionPortURI, String channel, MessageI message)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublication(publisherReceptionPortURI, channel, message, null);
	}

	public void publish(String publisherReceptionPortURI, String channel, ArrayList<MessageI> messages)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublications(publisherReceptionPortURI, channel, messages, null);
	}

	public void asyncPublishAndNotify(String publisherReceptionPortURI, String channel, MessageI message,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublication(publisherReceptionPortURI, channel, message, abnormalNotificationInboundPortURI);
	}

	public void asyncPublishAndNotify(String publisherReceptionPortURI, String channel, ArrayList<MessageI> messages,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublications(publisherReceptionPortURI, channel, messages, abnormalNotificationInboundPortURI);
	}

	protected void enqueuePublications(String publisherReceptionPortURI, String channel, List<MessageI> messages,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (messages == null || messages.isEmpty()) {
			return;
		}
		if (!this.acceptingInboundPublications) {
			this.traceMessage("Ignoring late publications on " + channel + " from " + publisherReceptionPortURI
					+ " (broker stopping)\n");
			return;
		}

		this.getRegisteredClient(publisherReceptionPortURI);
		Channel targetChannel = this.getChannel(channel);
		this.ensureChannelOpenAndAuthorised(targetChannel, publisherReceptionPortURI);

		for (MessageI message : messages) {
			if (message != null) {
				int pending = targetChannel.incrementPendingMessages();
				this.traceMessage("enqueuePublication channel=" + channel + " from=" + publisherReceptionPortURI
						+ " pending=" + pending + "\n");
				this.receptionQueue.offer(new PublishEnvelope(publisherReceptionPortURI, channel, message,
						abnormalNotificationInboundPortURI));
			}
		}
	}

	protected void enqueuePublication(String publisherReceptionPortURI, String channel, MessageI message,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (message == null) {
			return;
		}
		ArrayList<MessageI> single = new ArrayList<MessageI>(1);
		single.add(message);
		this.enqueuePublications(publisherReceptionPortURI, channel, single, abnormalNotificationInboundPortURI);
	}

	protected void receptionWorkerLoop() {
		while (this.running || !this.receptionQueue.isEmpty()) {
			try {
				PublishEnvelope envelope = this.receptionQueue.poll(200L, TimeUnit.MILLISECONDS);
				if (envelope != null) {
					this.traceMessage("reception->filter channel=" + envelope.channel + "\n");
					this.filteringQueue.put(envelope);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
		}
	}

	protected void filteringWorkerLoop() {
		while (this.running || !this.filteringQueue.isEmpty()) {
			try {
				PublishEnvelope envelope = this.filteringQueue.poll(200L, TimeUnit.MILLISECONDS);
				if (envelope == null) {
					continue;
				}

				Channel channel = this.channels.get(envelope.channel);
				if (channel == null) {
					this.markPublicationCompleted(envelope.channel);
					continue;
				}

				List<SubscriptionInfo> subscriptions = new ArrayList<SubscriptionInfo>(channel.subscriptionsView());
				AtomicInteger matchedRecipients = new AtomicInteger(0);

				try {
					this.filterParallelExecutor.submit(() -> subscriptions.parallelStream().forEach(subscription -> {
						try {
							MessageFilterI filter = subscription.getFilter();
							boolean matched = filter == null || filter.match(envelope.message);
							this.traceMessage("filter channel=" + envelope.channel + " recipient="
									+ subscription.getClient().getReceivingInboundURI() + " matched=" + matched + "\n");
							if (matched) {
								matchedRecipients.incrementAndGet();
								this.deliveryQueue.put(DeliveryEnvelope.delivery(envelope.channel, envelope.message,
										subscription.getClient().getOutboundPort()));
							}
						} catch (InterruptedException e) {
							Thread.currentThread().interrupt();
							throw new RuntimeException(e);
						} catch (RuntimeException e) {
							throw e;
						} catch (Exception e) {
							throw new RuntimeException(e);
						}
					})).get();
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					return;
				} catch (Exception e) {
					throw new RuntimeException(e);
				}

				if (matchedRecipients.get() == 0) {
					this.markPublicationCompleted(envelope.channel);
				} else {
					this.deliveryQueue.put(DeliveryEnvelope.completion(envelope.channel));
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
		}
	}

	protected void deliveryWorkerLoop() {
		while (this.running || !this.deliveryQueue.isEmpty()) {
			try {
				DeliveryEnvelope envelope = this.deliveryQueue.poll(200L, TimeUnit.MILLISECONDS);
				if (envelope == null) {
					continue;
				}
				if (envelope.completionMarker) {
					this.markPublicationCompleted(envelope.channel);
					continue;
				}
				if (this.channels.containsKey(envelope.channel)) {
					try {
						this.traceMessage("deliver channel=" + envelope.channel + " to="
								+ envelope.recipient.getPortURI() + "\n");
						envelope.recipient.receive(envelope.channel, envelope.message);
					} catch (Exception e) {
						e.printStackTrace();
					}
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
		}
	}

	protected void markPublicationCompleted(String channelName) {
		Channel channel = this.channels.get(channelName);
		if (channel == null) {
			return;
		}
		int remaining = channel.decrementPendingMessages();
		this.traceMessage("publicationCompleted channel=" + channelName + " remaining=" + remaining + "\n");
		if (remaining <= 0) {
			this.cleanupIfDrained(channelName);
		}
	}

	protected void cleanupIfDrained(String channelName) {
		Channel channel = this.channels.get(channelName);
		if (channel == null) {
			return;
		}
		if (channel.isDestroyWhenEmpty() && channel.getPendingMessages() <= 0) {
			this.forceDestroyChannelLocally(channelName);
		}
	}

	protected void purgeQueuesForChannel(String channel) {
		this.receptionQueue.removeIf(envelope -> channel.equals(envelope.channel));
		this.filteringQueue.removeIf(envelope -> channel.equals(envelope.channel));
		this.deliveryQueue.removeIf(envelope -> channel.equals(envelope.channel));
	}

	protected void forceDestroyChannelLocally(String channelName) {
		Channel removedChannel = this.channels.remove(channelName);
		if (removedChannel == null) {
			return;
		}
		String creator = removedChannel.getCreatorReceptionPortURI();
		if (creator != null) {
			ClientInfo client = this.registeredClients.get(creator);
			if (client != null) {
				client.decrementCreatedChannelCount();
			}
		}
		removedChannel.clearSubscriptions();
	}

	protected ClientInfo getRegisteredClient(String receptionPortURI) throws UnknownIdentifierException {
		ClientInfo client = this.registeredClients.get(receptionPortURI);
		if (client == null) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		return client;
	}

	protected Channel getChannel(String channelName) throws UnknownChannelException {
		Channel channel = this.channels.get(channelName);
		if (channel == null) {
			throw new UnknownChannelException(channelName);
		}
		return channel;
	}

	protected void ensureAuthorised(Channel channel, String receptionPortURI) throws UnauthorisedClientException {
		if (!channel.isAuthorised(receptionPortURI)) {
			throw new UnauthorisedClientException(receptionPortURI + " not authorised on " + channel.getName());
		}
	}

	protected void ensureChannelOpenAndAuthorised(Channel channel, String receptionPortURI)
			throws UnknownChannelException, UnauthorisedClientException {
		if (!channel.isAcceptingPublications()) {
			throw new UnknownChannelException(channel.getName());
		}
		this.ensureAuthorised(channel, receptionPortURI);
	}

	protected void ensureChannelCreator(Channel channel, String receptionPortURI) throws UnauthorisedClientException {
		if (channel.getCreatorReceptionPortURI() == null
				|| !receptionPortURI.equals(channel.getCreatorReceptionPortURI())) {
			throw new UnauthorisedClientException(receptionPortURI + " is not creator of " + channel.getName());
		}
	}

	protected List<String> findChannelNamesCreatedBy(String receptionPortURI) {
		ArrayList<String> ownedChannels = new ArrayList<String>();
		for (Channel channel : this.channels.values()) {
			if (receptionPortURI.equals(channel.getCreatorReceptionPortURI())) {
				ownedChannels.add(channel.getName());
			}
		}
		return ownedChannels;
	}

	protected void removeSubscriptionFromAllChannels(String receptionPortURI) {
		for (Channel channel : this.channels.values()) {
			channel.removeSubscriptionSilently(receptionPortURI);
		}
	}

	protected void registerOrUpdateRemoteClient(String receptionPortURI, RegistrationClass rc) {
		this.registeredClients.compute(receptionPortURI, (key, current) -> {
			if (current == null) {
				return new ClientInfo(receptionPortURI, rc, null);
			}
			current.setRegistrationClass(rc);
			return current;
		});
	}

	protected void unregisterRemoteClient(String receptionPortURI) {
		this.registeredClients.remove(receptionPortURI);
		this.removeSubscriptionFromAllChannels(receptionPortURI);
	}

	protected boolean createRemoteChannelIfAbsent(String creatorReceptionURI, String channelName,
			String authorisedUsers) {
		Channel fresh = new Channel(channelName, creatorReceptionURI, authorisedUsers);
		Channel previous = this.channels.putIfAbsent(channelName, fresh);
		if (previous == null && creatorReceptionURI != null) {
			ClientInfo creator = this.registeredClients.get(creatorReceptionURI);
			if (creator != null) {
				creator.tryIncrementCreatedChannelCount(0);
			}
			return true;
		}
		return false;
	}

	protected void updateRemoteAuthorisedUsersIfPresent(String channelName, String authorisedUsers) {
		this.channels.computeIfPresent(channelName, (key, channel) -> {
			channel.setAuthorisedUsers(authorisedUsers);
			return channel;
		});
	}

	protected void markRemoteChannelDestroyWhenDrained(String channelName) {
		this.channels.computeIfPresent(channelName, (key, channel) -> {
			channel.stopAcceptingAndDestroyWhenDrained();
			return channel;
		});
	}

	protected void enqueueRemotePublicationIfChannelOpen(String publisherReceptionPortURI, String channelName,
			MessageI message) {
		this.channels.computeIfPresent(channelName, (key, channel) -> {
			if (!channel.isAcceptingPublications()) {
				return channel;
			}
			channel.incrementPendingMessages();
			this.receptionQueue.offer(new PublishEnvelope(publisherReceptionPortURI, channelName, message, null));
			this.traceMessage("[BROKER " + this.brokerId + "] remote publication channel=" + channelName + " from="
					+ publisherReceptionPortURI + "\n");
			return channel;
		});
	}

	@Override
	public synchronized void finalise() throws Exception {
		this.acceptingInboundPublications = false;
		this.running = false;
		if (this.notificationPort.connected()) {
			this.doPortDisconnection(this.notificationPort.getPortURI());
		}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws fr.sorbonne_u.components.exceptions.ComponentShutdownException {
		this.acceptingInboundPublications = false;
		this.running = false;
		this.filterParallelExecutor.shutdown();
		try {
			if (this.registrationIn != null && this.registrationIn.isPublished()) {
				try {
					this.registrationIn.unpublishPort();
				} catch (Exception ignore) {
				}
			}
			if (this.publishingIn != null && this.publishingIn.isPublished()) {
				try {
					this.publishingIn.unpublishPort();
				} catch (Exception ignore) {
				}
			}
			if (this.privilegedIn != null && this.privilegedIn.isPublished()) {
				try {
					this.privilegedIn.unpublishPort();
				} catch (Exception ignore) {
				}
			}
			if (this.notificationPort != null && this.notificationPort.isPublished()) {
				try {
					this.notificationPort.unpublishPort();
				} catch (Exception ignore) {
				}
			}

			for (ClientInfo client : this.registeredClients.values()) {
				if (client.getOutboundPort() != null) {
					try {
						if (client.getOutboundPort().connected()) {
							this.doPortDisconnection(client.getOutboundPort().getPortURI());
						}
					} catch (Exception ignore) {
					}
					try {
						if (client.getOutboundPort().isPublished()) {
							client.getOutboundPort().unpublishPort();
						}
					} catch (Exception ignore) {
					}
					try {
						client.getOutboundPort().destroyPort();
					} catch (Exception ignore) {
					}
				}
			}
			this.registeredClients.clear();
			this.channels.clear();
		} catch (Exception e) {
			e.printStackTrace();
		}
		super.shutdown();
	}
}