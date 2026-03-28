package fr.sorbonne_u.cps.pubsub.system.broker;

import java.util.ArrayList;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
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

	public static String publishingPortURI() { return BROKER_PUB_URI; }
	public static String registrationPortURI() { return BROKER_REG_URI; }
	public static String privilegedPortURI() { return BROKER_PRIV_URI; }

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

		DeliveryEnvelope(String channel, MessageI message, BrokerOutBoundPort recipient, boolean completionMarker) {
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
		final String clientReceivingInboundURI;
		volatile RegistrationClass rc;
		final BrokerOutBoundPort toClient;

		ClientInfo(String clientReceivingInboundURI, RegistrationClass rc, BrokerOutBoundPort toClient) {
			this.clientReceivingInboundURI = clientReceivingInboundURI;
			this.rc = rc;
			this.toClient = toClient;
		}
	}

	protected static final class SubscriptionInfo {
		final ClientInfo client;
		volatile MessageFilterI filter;

		SubscriptionInfo(ClientInfo client, MessageFilterI filter) {
			this.client = client;
			this.filter = filter;
		}
	}

	protected static final class Channel {
		final String name;
		final String creatorReceptionPortURI;
		final ConcurrentHashMap<String, SubscriptionInfo> subscriptions;
		final ReentrantReadWriteLock adminLock;
		AtomicInteger pendingMessages;
		volatile String authorisedUsersRegularExpression;
		volatile Pattern authorisedUsersPattern;
		volatile boolean acceptingPublications;
		volatile boolean destroyWhenEmpty;

		Channel(String name, String creatorReceptionPortURI, String authorisedUsersRegularExpression) {
			this.name = name;
			this.creatorReceptionPortURI = creatorReceptionPortURI;
			this.subscriptions = new ConcurrentHashMap<String, SubscriptionInfo>();
			this.adminLock = new ReentrantReadWriteLock(true);
			this.pendingMessages = new AtomicInteger(0);
			this.acceptingPublications = true;
			this.destroyWhenEmpty = false;
			this.setAuthorisedUsers(authorisedUsersRegularExpression);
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
	}

	protected final int standardChannelQuota;
	protected final int premiumChannelQuota;
	protected final int acceptWorkerCount;
	protected final int publishWorkerCount;
	protected final int filterWorkerCount;
	protected final int receiveWorkerCount;

	protected final ReentrantLock lifecycleLock;
	protected final ConcurrentHashMap<String, ClientInfo> registeredClients;
	protected final ConcurrentHashMap<String, Channel> channels;
	protected final ConcurrentHashMap<String, AtomicInteger> createdChannelCounts;

	protected final BlockingQueue<PublishEnvelope> receptionQueue;
	protected final BlockingQueue<PublishEnvelope> filteringQueue;
	protected final BlockingQueue<DeliveryEnvelope> deliveryQueue;

	protected final int acceptExecutorIndex;
	protected final int publishExecutorIndex;
	protected final int filterExecutorIndex;
	protected final int receiveExecutorIndex;
	protected volatile boolean running;
	protected volatile boolean acceptingInboundPublications;

	protected final BrokerInBoundPort registrationIn;
	protected final BrokerPublishingInboundPort publishingIn;
	protected final BrokerPrivilegedInboundPort privilegedIn;
	protected final AbnormalTerminationNotificationOutboundPort notificationPort;

	protected Broker() throws Exception {
		this(DEFAULT_STANDARD_QUOTA, DEFAULT_PREMIUM_QUOTA, DEFAULT_PUBLISH_THREADS, DEFAULT_FILTER_THREADS,
				DEFAULT_RECEIVE_THREADS);
	}

	protected Broker(int stdChannelQuota, int premiumChannelQuota) throws Exception {
		this(stdChannelQuota, premiumChannelQuota, DEFAULT_PUBLISH_THREADS, DEFAULT_FILTER_THREADS,
				DEFAULT_RECEIVE_THREADS);
	}

	protected Broker(int stdChannelQuota, int premiumChannelQuota, int publishThreads, int filterThreads,
			int receiveThreads) throws Exception {
		super(1, 0);

		this.standardChannelQuota = stdChannelQuota;
		this.premiumChannelQuota = premiumChannelQuota;
		this.acceptWorkerCount = DEFAULT_ACCEPT_THREADS;
		this.publishWorkerCount = publishThreads;
		this.filterWorkerCount = filterThreads;
		this.receiveWorkerCount = receiveThreads;

		this.lifecycleLock = new ReentrantLock(true);
		this.registeredClients = new ConcurrentHashMap<String, ClientInfo>();
		this.channels = new ConcurrentHashMap<String, Channel>();
		this.createdChannelCounts = new ConcurrentHashMap<String, AtomicInteger>();

		this.receptionQueue = new LinkedBlockingQueue<PublishEnvelope>();
		this.filteringQueue = new LinkedBlockingQueue<PublishEnvelope>();
		this.deliveryQueue = new LinkedBlockingQueue<DeliveryEnvelope>();

		this.createNewExecutorService(POOL_ACCEPT_URI, this.acceptWorkerCount, false);
		this.createNewExecutorService(POOL_PUBLISH_URI, publishThreads, false);
		this.createNewExecutorService(POOL_FILTER_URI, filterThreads, false);
		this.createNewExecutorService(POOL_RECEIVE_URI, receiveThreads, false);
		this.acceptExecutorIndex = this.getExecutorServiceIndex(POOL_ACCEPT_URI);
		this.publishExecutorIndex = this.getExecutorServiceIndex(POOL_PUBLISH_URI);
		this.filterExecutorIndex = this.getExecutorServiceIndex(POOL_FILTER_URI);
		this.receiveExecutorIndex = this.getExecutorServiceIndex(POOL_RECEIVE_URI);

		for (int i = 0; i < NB_DEFAULT_CHANNELS; i++) {
			String name = "channel" + i;
			this.channels.put(name, new Channel(name, null, ".*"));
		}

		this.notificationPort = new AbnormalTerminationNotificationOutboundPort(this);
		this.notificationPort.publishPort();

		this.registrationIn = new BrokerInBoundPort(BROKER_REG_URI, this);
		this.registrationIn.publishPort();

		this.publishingIn = new BrokerPublishingInboundPort(
				BROKER_PUB_URI, this.acceptExecutorIndex, this, this.notificationPort);
		this.publishingIn.publishPort();

		this.privilegedIn = new BrokerPrivilegedInboundPort(
				BROKER_PRIV_URI, this.acceptExecutorIndex, this, this.notificationPort);
		this.privilegedIn.publishPort();

		this.getTracer().setTitle(this.getClass().getSimpleName());
		this.getTracer().setRelativePosition(1, 0);
		this.toggleTracing();
		this.traceMessage("Broker started. Reg=" + BROKER_REG_URI + " Pub=" + BROKER_PUB_URI + " (Priv="
				+ BROKER_PRIV_URI + ")");
	}
	
	/*
	 * Initiation du pipeline
	 */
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

	protected AtomicInteger counterFor(String receptionPortURI) {
		AtomicInteger created = this.createdChannelCounts.get(receptionPortURI);
		if (created == null) {
			AtomicInteger fresh = new AtomicInteger(0);
			AtomicInteger previous = this.createdChannelCounts.putIfAbsent(receptionPortURI, fresh);
			created = previous == null ? fresh : previous;
		}
		return created;
	}

	public boolean registered(String receptionPortURI) {
		return this.registeredClients.containsKey(receptionPortURI);
	}

	public boolean registered(String receptionPortURI, RegistrationClass rc) throws UnknownIdentifierException {
		ClientInfo ci = this.registeredClients.get(receptionPortURI);
		if (ci == null) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		return ci.rc == rc;
	}

	public String register(String receptionPortURI, RegistrationClass rc) throws AlreadyRegisteredException {
		if (receptionPortURI == null || receptionPortURI.isEmpty()) {
			throw new IllegalArgumentException("receptionPortURI must not be null or empty");
		}

		this.lifecycleLock.lock();
		try {
			if (this.registeredClients.containsKey(receptionPortURI)) {
				throw new AlreadyRegisteredException(receptionPortURI);
			}

			BrokerOutBoundPort out = new BrokerOutBoundPort(AbstractPort.generatePortURI(), this);
			out.publishPort();
			this.doPortConnection(out.getPortURI(), receptionPortURI, ReceivingConnector.class.getCanonicalName());

			this.registeredClients.put(receptionPortURI, new ClientInfo(receptionPortURI, rc, out));
			this.counterFor(receptionPortURI);
			this.traceMessage("Registered: " + receptionPortURI + " (" + rc + ")");
			return rc == RegistrationClass.FREE ? BROKER_PUB_URI : BROKER_PRIV_URI;
		} catch (AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws UnknownIdentifierException, AlreadyRegisteredException {
		this.lifecycleLock.lock();
		try {
			ClientInfo ci = this.registeredClients.get(receptionPortURI);
			if (ci == null) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			if (ci.rc == rc) {
				throw new AlreadyRegisteredException(receptionPortURI);
			}
			ci.rc = rc;
			return rc == RegistrationClass.FREE ? BROKER_PUB_URI : BROKER_PRIV_URI;
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	public void unregister(String receptionPortURI) throws UnknownIdentifierException {
		this.lifecycleLock.lock();
		try {
			ClientInfo ci = this.registeredClients.remove(receptionPortURI);
			if (ci == null) {
				throw new UnknownIdentifierException(receptionPortURI);
			}

			for (Channel c : this.channels.values()) {
				c.subscriptions.remove(receptionPortURI);
			}

			for (Channel c : this.channels.values()) {
				if (receptionPortURI.equals(c.creatorReceptionPortURI)) {
					this.forceDestroyChannelLocally(c.name);
					this.purgeQueuesForChannel(c.name);
				}
			}
			this.createdChannelCounts.remove(receptionPortURI);

			try {
				this.doPortDisconnection(ci.toClient.getPortURI());
			} catch (Exception ignore) { }
			try {
				ci.toClient.unpublishPort();
			} catch (Exception ignore) { }
			try {
				ci.toClient.destroyPort();
			} catch (Exception ignore) { }
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	public boolean channelExist(String channel) {
		return this.channels.containsKey(channel);
	}

	public boolean channelAuthorised(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		if (!this.registeredClients.containsKey(receptionPortURI)) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		return c.isAuthorised(receptionPortURI);
	}

	public boolean subscribed(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		if (!this.registeredClients.containsKey(receptionPortURI)) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		return c.subscriptions.containsKey(receptionPortURI);
	}

	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		ClientInfo ci = this.registeredClients.get(receptionPortURI);
		if (ci == null) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		c.adminLock.writeLock().lock();
		try {
			if (!c.acceptingPublications) {
				throw new UnknownChannelException(channel);
			}
			if (!c.isAuthorised(receptionPortURI)) {
				throw new UnauthorisedClientException(receptionPortURI + " not authorised on " + channel);
			}
			c.subscriptions.put(receptionPortURI, new SubscriptionInfo(ci, filter));
		} finally {
			c.adminLock.writeLock().unlock();
		}
	}

	public void unsubscribe(String receptionPortURI, String channel) throws UnknownIdentifierException,
			UnknownChannelException, UnauthorisedClientException, NotSubscribedChannelException {
		if (!this.registeredClients.containsKey(receptionPortURI)) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		c.adminLock.writeLock().lock();
		try {
			if (!c.isAuthorised(receptionPortURI)) {
				throw new UnauthorisedClientException(receptionPortURI + " not authorised on " + channel);
			}
			if (c.subscriptions.remove(receptionPortURI) == null) {
				throw new NotSubscribedChannelException(channel);
			}
		} finally {
			c.adminLock.writeLock().unlock();
		}
	}

	public boolean modifyFilter(String receptionPortURI, String channel, MessageFilterI filter)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException,
			NotSubscribedChannelException {
		if (!this.registeredClients.containsKey(receptionPortURI)) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		c.adminLock.writeLock().lock();
		try {
			if (!c.isAuthorised(receptionPortURI)) {
				throw new UnauthorisedClientException(receptionPortURI + " not authorised on " + channel);
			}
			SubscriptionInfo si = c.subscriptions.get(receptionPortURI);
			if (si == null) {
				throw new NotSubscribedChannelException(channel);
			}
			boolean changed = si.filter != filter;
			si.filter = filter;
			return changed;
		} finally {
			c.adminLock.writeLock().unlock();
		}
	}

	public boolean hasCreatedChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		if (!this.registeredClients.containsKey(receptionPortURI)) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		return receptionPortURI.equals(c.creatorReceptionPortURI);
	}

	public boolean channelQuotaReached(String receptionPortURI) throws UnknownIdentifierException {
		ClientInfo ci = this.registeredClients.get(receptionPortURI);
		if (ci == null) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		int quota = this.quotaFor(ci.rc);
		if (quota <= 0) {
			return true;
		}
		return this.counterFor(receptionPortURI).get() >= quota;
	}

	public void createChannel(String receptionPortURI, String channel, String authorisedUsers)
			throws UnknownIdentifierException, AlreadyExistingChannelException, ChannelQuotaExceededException {
		ClientInfo ci = this.registeredClients.get(receptionPortURI);
		if (ci == null) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		if (ci.rc == RegistrationClass.FREE) {
			throw new UnknownIdentifierException("FREE clients cannot create channels: " + receptionPortURI);
		}

		this.lifecycleLock.lock();
		try {
			if (this.channels.containsKey(channel)) {
				throw new AlreadyExistingChannelException(channel);
			}
			AtomicInteger created = this.counterFor(receptionPortURI);
			int quota = this.quotaFor(ci.rc);
			if (quota > 0 && created.get() >= quota) {
				throw new ChannelQuotaExceededException(
						"quota exceeded for " + receptionPortURI + " (" + ci.rc + "): "
						+ created.get() + "/" + quota);
			}
			Channel fresh = new Channel(channel, receptionPortURI, authorisedUsers);
			Channel previous = this.channels.putIfAbsent(channel, fresh);
			if (previous != null) {
				throw new AlreadyExistingChannelException(channel);
			}
			created.incrementAndGet();
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	public boolean isAuthorisedUser(String channel, String uri) throws UnknownChannelException {
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		return c.isAuthorised(uri);
	}

	public void modifyAuthorisedUsers(String receptionPortURI, String channel, String authorisedUsers)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (!this.registeredClients.containsKey(receptionPortURI)) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		c.adminLock.writeLock().lock();
		try {
			if (c.creatorReceptionPortURI == null || !receptionPortURI.equals(c.creatorReceptionPortURI)) {
				throw new UnauthorisedClientException(receptionPortURI + " is not creator of " + channel);
			}
			c.setAuthorisedUsers(authorisedUsers);
		} finally {
			c.adminLock.writeLock().unlock();
		}
	}

	public void destroyChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		c.adminLock.writeLock().lock();
		try {
			this.checkChannelCreatorUnderLock(receptionPortURI, c);
			c.acceptingPublications = false;
			c.destroyWhenEmpty = true;
		} finally {
			c.adminLock.writeLock().unlock();
		}
		this.cleanupIfDrained(channel);
	}

	public void destroyChannelNow(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		c.adminLock.writeLock().lock();
		try {
			this.checkChannelCreatorUnderLock(receptionPortURI, c);
			c.acceptingPublications = false;
			c.destroyWhenEmpty = true;
		} finally {
			c.adminLock.writeLock().unlock();
		}
		this.forceDestroyChannelLocally(channel);
		this.purgeQueuesForChannel(channel);
	}

	protected void checkChannelCreatorUnderLock(String receptionPortURI, Channel c)
			throws UnknownIdentifierException, UnauthorisedClientException {
		if (!this.registeredClients.containsKey(receptionPortURI)) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		if (c.creatorReceptionPortURI == null || !receptionPortURI.equals(c.creatorReceptionPortURI)) {
			throw new UnauthorisedClientException(receptionPortURI + " is not creator of " + c.name);
		}
	}

	public void publish(String publisherReceptionPortURI, String channel, MessageI message)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublication(publisherReceptionPortURI, channel, message, null);
	}

	public void publish(String publisherReceptionPortURI, String channel, ArrayList<MessageI> messages)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (messages == null || messages.isEmpty()) {
			return;
		}
		for (MessageI m : messages) {
			this.enqueuePublication(publisherReceptionPortURI, channel, m, null);
		}
	}

	public void asyncPublishAndNotify(String publisherReceptionPortURI, String channel, MessageI message,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublication(publisherReceptionPortURI, channel, message, abnormalNotificationInboundPortURI);
	}

	public void asyncPublishAndNotify(String publisherReceptionPortURI, String channel, ArrayList<MessageI> messages,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (messages == null || messages.isEmpty()) {
			return;
		}
		for (MessageI m : messages) {
			this.enqueuePublication(publisherReceptionPortURI, channel, m, abnormalNotificationInboundPortURI);
		}
	}

	protected void enqueuePublication(String publisherReceptionPortURI, String channel, MessageI message,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (!this.acceptingInboundPublications) {
			this.traceMessage("Ignoring late publication on " + channel + " from " + publisherReceptionPortURI + " (broker stopping)\n");
			return;
		}
		ClientInfo publisher = this.registeredClients.get(publisherReceptionPortURI);
		if (publisher == null) {
			throw new UnknownIdentifierException(publisherReceptionPortURI);
		}
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		c.adminLock.readLock().lock();
		try {
			if (!c.acceptingPublications) {
				throw new UnknownChannelException(channel);
			}
			if (!c.isAuthorised(publisherReceptionPortURI)) {
				throw new UnauthorisedClientException(publisherReceptionPortURI + " not authorised on " + channel);
			}
			c.pendingMessages.incrementAndGet();
			this.traceMessage("enqueuePublication channel=" + channel + " from=" + publisherReceptionPortURI
					+ " pending=" + c.pendingMessages + "\n");
			this.receptionQueue.offer(new PublishEnvelope(
					publisherReceptionPortURI,
					channel,
					message,
					abnormalNotificationInboundPortURI));
		} finally {
			c.adminLock.readLock().unlock();
		}
	}

	protected void receptionWorkerLoop() {
		while (this.running || !this.receptionQueue.isEmpty()) {
			try {
				PublishEnvelope env = this.receptionQueue.poll(200L, TimeUnit.MILLISECONDS);
				if (env != null) {
					this.traceMessage("reception->filter channel=" + env.channel + "\n");
					this.filteringQueue.put(env);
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
				PublishEnvelope env = this.filteringQueue.poll(200L, TimeUnit.MILLISECONDS);
				if (env == null) {
					continue;
				}
				Channel c = this.channels.get(env.channel);
				if (c == null) {
					this.markPublicationCompleted(env.channel);
					continue;
				}

				int matchedRecipients = 0;
				for (SubscriptionInfo si : c.subscriptions.values()) {
					try {
						MessageFilterI f = si.filter;
						boolean matched = f == null || f.match(env.message);
						this.traceMessage("filter channel=" + env.channel + " recipient="
								+ si.client.clientReceivingInboundURI + " matched=" + matched + "\n");
						if (matched) {
							matchedRecipients += 1;
							this.deliveryQueue.put(DeliveryEnvelope.delivery(env.channel, env.message, si.client.toClient));
						}
					} catch (Exception e) {
						e.printStackTrace();
					}
				}

				if (matchedRecipients == 0) {
					this.markPublicationCompleted(env.channel);
				} else {
					this.deliveryQueue.put(DeliveryEnvelope.completion(env.channel));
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
				DeliveryEnvelope env = this.deliveryQueue.poll(200L, TimeUnit.MILLISECONDS);
				if (env == null) {
					continue;
				}
				if (env.completionMarker) {
					this.markPublicationCompleted(env.channel);
					continue;
				}
				if (this.channels.containsKey(env.channel)) {
					try {
						this.traceMessage("deliver channel=" + env.channel + " to="
								+ env.recipient.getPortURI() + "\n");
						env.recipient.receive(env.channel, env.message);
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

	protected void markPublicationCompleted(String channel) {
		Channel c = this.channels.get(channel);
		if (c == null) {
			return;
		}
		int remaining = c.pendingMessages.decrementAndGet();
		this.traceMessage("publicationCompleted channel=" + channel + " remaining=" + remaining + "\n");
		if (remaining <= 0) {
			this.cleanupIfDrained(channel);
		}
	}

	protected void cleanupIfDrained(String channel) {
		Channel c = this.channels.get(channel);
		if (c == null) {
			return;
		}
		c.adminLock.writeLock().lock();
		try {
			if (c.destroyWhenEmpty && c.pendingMessages.get() <= 0) {
				this.forceDestroyChannelLocally(channel);
			}
		} finally {
			c.adminLock.writeLock().unlock();
		}
	}

	protected void purgeQueuesForChannel(String channel) {
		this.receptionQueue.removeIf(env -> channel.equals(env.channel));
		this.filteringQueue.removeIf(env -> channel.equals(env.channel));
		this.deliveryQueue.removeIf(env -> channel.equals(env.channel));
	}

	protected void forceDestroyChannelLocally(String channel) {
		this.lifecycleLock.lock();
		try {
			Channel removed = this.channels.remove(channel);
			if (removed == null) {
				return;
			}
			if (removed.creatorReceptionPortURI != null) {
				AtomicInteger current = this.createdChannelCounts.get(removed.creatorReceptionPortURI);
				if (current != null) {
					if (current.decrementAndGet() <= 0) {
						this.createdChannelCounts.remove(removed.creatorReceptionPortURI);
					}
				}
			}
			removed.subscriptions.clear();
		} finally {
			this.lifecycleLock.unlock();
		}
	}


	protected void awaitProcessingDrained(long timeoutMillis) {
		long deadline = System.currentTimeMillis() + timeoutMillis;
		while (System.currentTimeMillis() < deadline) {
			boolean queuesEmpty = this.receptionQueue.isEmpty()
					&& this.filteringQueue.isEmpty()
					&& this.deliveryQueue.isEmpty();
			boolean noPending = true;
			for (Channel c : this.channels.values()) {
				if (c.pendingMessages.get() > 0) {
					noPending = false;
					break;
				}
			}
			if (queuesEmpty && noPending) {
				return;
			}
			try {
				Thread.sleep(50L);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
		}
		this.traceMessage("Broker shutdown with residual work: reception=" + this.receptionQueue.size()
				+ " filtering=" + this.filteringQueue.size()
				+ " delivery=" + this.deliveryQueue.size() + "\n");
	}

	@Override
	public synchronized void finalise() throws Exception {
		this.acceptingInboundPublications = false;
		this.running = false;
		this.awaitProcessingDrained(3000L);
		if (this.notificationPort.connected()) {
			this.doPortDisconnection(this.notificationPort.getPortURI());
		}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws fr.sorbonne_u.components.exceptions.ComponentShutdownException {
		this.acceptingInboundPublications = false;
		this.running = false;
		this.awaitProcessingDrained(3000L);
		try {
			if (this.registrationIn != null && this.registrationIn.isPublished()) {
				try { this.registrationIn.unpublishPort(); } catch (Exception ignore) { }
			}
			if (this.publishingIn != null && this.publishingIn.isPublished()) {
				try { this.publishingIn.unpublishPort(); } catch (Exception ignore) { }
			}
			if (this.privilegedIn != null && this.privilegedIn.isPublished()) {
				try { this.privilegedIn.unpublishPort(); } catch (Exception ignore) { }
			}
			if (this.notificationPort != null && this.notificationPort.isPublished()) {
				try { this.notificationPort.unpublishPort(); } catch (Exception ignore) { }
			}

			this.lifecycleLock.lock();
			try {
				for (ClientInfo ci : this.registeredClients.values()) {
					if (ci.toClient != null) {
						try {
							if (ci.toClient.connected()) {
								this.doPortDisconnection(ci.toClient.getPortURI());
							}
						} catch (Exception ignore) { }
						try {
							if (ci.toClient.isPublished()) ci.toClient.unpublishPort();
						} catch (Exception ignore) { }
						try {
							ci.toClient.destroyPort();
						} catch (Exception ignore) { }
					}
				}
				this.registeredClients.clear();
				this.channels.clear();
				this.createdChannelCounts.clear();
			} finally {
				this.lifecycleLock.unlock();
			}
		} catch (Exception e) {
			e.printStackTrace();
		}
		super.shutdown();
	}
}
