package fr.sorbonne_u.cps.pubsub.system.broker;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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

		public PublishEnvelope(String publisherReceptionPortURI, String channel, MessageI message,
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
		public volatile RegistrationClass rc;
		final BrokerOutBoundPort toClient;

		public ClientInfo(String clientReceivingInboundURI, RegistrationClass rc, BrokerOutBoundPort toClient) {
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
		public final String name;
		public final String creatorReceptionPortURI;
		public final ConcurrentHashMap<String, SubscriptionInfo> subscriptions;
		public final ReentrantReadWriteLock adminLock;
		public AtomicInteger pendingMessages;
		public volatile String authorisedUsersRegularExpression;
		volatile Pattern authorisedUsersPattern;
		public volatile boolean acceptingPublications;
		public volatile boolean destroyWhenEmpty;

		public Channel(String name, String creatorReceptionPortURI, String authorisedUsersRegularExpression) {
			this.name = name;
			this.creatorReceptionPortURI = creatorReceptionPortURI;
			this.subscriptions = new ConcurrentHashMap<String, SubscriptionInfo>();
			this.adminLock = new ReentrantReadWriteLock(true);
			this.pendingMessages = new AtomicInteger(0);
			this.acceptingPublications = true;
			this.destroyWhenEmpty = false;
			this.setAuthorisedUsers(authorisedUsersRegularExpression);
		}

		public void setAuthorisedUsers(String regex) {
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
	protected final ConcurrentHashMap<String, AtomicInteger> createdChannelCounts;

	protected final BlockingQueue<PublishEnvelope> receptionQueue;
	protected final BlockingQueue<PublishEnvelope> filteringQueue;
	protected final BlockingQueue<DeliveryEnvelope> deliveryQueue;

	protected final int acceptExecutorIndex;
	protected final int publishExecutorIndex;
	protected final int filterExecutorIndex;
	protected final int receiveExecutorIndex;
	protected final ExecutorService filterParallelExecutor;
	protected volatile boolean running;
	protected volatile boolean acceptingInboundPublications;

	protected final BrokerInBoundPort registrationIn;
	protected final BrokerPublishingInboundPort publishingIn;
	protected final BrokerPrivilegedInboundPort privilegedIn;
	protected final AbnormalTerminationNotificationOutboundPort notificationPort;

	protected Broker() throws Exception {
		this("broker", BROKER_REG_URI, BROKER_PUB_URI, BROKER_PRIV_URI,
				DEFAULT_STANDARD_QUOTA, DEFAULT_PREMIUM_QUOTA,
				DEFAULT_PUBLISH_THREADS, DEFAULT_FILTER_THREADS, DEFAULT_RECEIVE_THREADS);
	}

	protected Broker(int stdChannelQuota, int premiumChannelQuota) throws Exception {
		this("broker", BROKER_REG_URI, BROKER_PUB_URI, BROKER_PRIV_URI,
				stdChannelQuota, premiumChannelQuota,
				DEFAULT_PUBLISH_THREADS, DEFAULT_FILTER_THREADS, DEFAULT_RECEIVE_THREADS);
	}

	protected Broker(int stdChannelQuota, int premiumChannelQuota, int publishThreads, int filterThreads,
			int receiveThreads) throws Exception {
		this("broker", BROKER_REG_URI, BROKER_PUB_URI, BROKER_PRIV_URI,
				stdChannelQuota, premiumChannelQuota, publishThreads, filterThreads, receiveThreads);
	}

	protected Broker(String brokerId,
			String registrationInboundURI,
			String publishingInboundURI,
			String privilegedInboundURI,
			int stdChannelQuota,
			int premiumChannelQuota,
			int publishThreads,
			int filterThreads,
			int receiveThreads) throws Exception {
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
		this.createdChannelCounts = new ConcurrentHashMap<String, AtomicInteger>();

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

		int parallelism = Runtime.getRuntime().availableProcessors();
		this.filterParallelExecutor = Executors.newFixedThreadPool(parallelism);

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

	protected int counterFor(String receptionPortURI) {
		AtomicInteger cnt = this.createdChannelCounts.get(receptionPortURI);
		return cnt == null ? 0 : cnt.get();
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

		BrokerOutBoundPort out = null;
		try {
			out = new BrokerOutBoundPort(AbstractPort.generatePortURI(), this);
			out.publishPort();
			this.doPortConnection(out.getPortURI(), receptionPortURI, ReceivingConnector.class.getCanonicalName());

			ClientInfo newClient = new ClientInfo(receptionPortURI, rc, out);

			// Inset atomic
			ClientInfo existing = this.registeredClients.putIfAbsent(receptionPortURI, newClient);
			if (existing != null) {
				// Deja enregistrer dc on clean
				cleanupPort(out);
				throw new AlreadyRegisteredException(receptionPortURI);
			}

			// Verifier que le counter existe
			this.createdChannelCounts.computeIfAbsent(receptionPortURI, k -> new AtomicInteger(0));

			this.traceMessage("Registered: " + receptionPortURI + " (" + rc + ")");
			return rc == RegistrationClass.FREE ? this.publishingInboundURI : this.privilegedInboundURI;

		} catch (AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			// Au cas ou
			if (out != null) {
				cleanupPort(out);
			}
			throw new RuntimeException(e);
		}
	}

	// Helper pour clean le port (disconnect, unpublish, destroy)
	private void cleanupPort(BrokerOutBoundPort port) {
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
		try {
			this.registeredClients.compute(receptionPortURI, (key, ci) -> {
				if (ci == null) {
					throw new RuntimeException(new UnknownIdentifierException(receptionPortURI));
				}
				if (ci.rc == rc) {
					throw new RuntimeException(new AlreadyRegisteredException(receptionPortURI));
				}
				ci.rc = rc;
				return ci;
			});
		} catch (RuntimeException e) {
			// Extraire la cause
			if (e.getCause() instanceof UnknownIdentifierException) {
				throw (UnknownIdentifierException) e.getCause();
			} else if (e.getCause() instanceof AlreadyRegisteredException) {
				throw (AlreadyRegisteredException) e.getCause();
			}
			// Sinon la relancer
			throw e;
		}
		return rc == RegistrationClass.FREE ? this.publishingInboundURI : this.privilegedInboundURI;
	}

	public void unregister(String receptionPortURI) throws UnknownIdentifierException {
		ClientInfo ci = this.registeredClients.remove(receptionPortURI);
		if (ci == null) {
			throw new UnknownIdentifierException(receptionPortURI);
		}

		// L'iterator est safe pr les concurrents modifications
		for (Channel c : this.channels.values()) {
			c.subscriptions.remove(receptionPortURI);
		}

		// Destroy channels
		for (Channel c : this.channels.values()) {
			if (receptionPortURI.equals(c.creatorReceptionPortURI)) {
				this.forceDestroyChannelLocally(c.name);
				this.purgeQueuesForChannel(c.name);
			}
		}

		this.createdChannelCounts.remove(receptionPortURI);

		// Clean up
		try {
			if (ci.toClient.connected()) {
				this.doPortDisconnection(ci.toClient.getPortURI());
			}
		} catch (Exception ignore) {
		}
		try {
			ci.toClient.unpublishPort();
		} catch (Exception ignore) {
		}
		try {
			ci.toClient.destroyPort();
		} catch (Exception ignore) {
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
			this.traceMessage("Unsubscribed: " + receptionPortURI + " ( from channel => " + channel + ")");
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
		// counterFor retourne le nb de channels créer par l'user
		return this.counterFor(receptionPortURI) >= quota;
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

		Channel fresh = new Channel(channel, receptionPortURI, authorisedUsers);
		Channel existing = this.channels.putIfAbsent(channel, fresh);
		if (existing != null) {
			throw new AlreadyExistingChannelException(channel);
		}

		try {
			// Récupérer ou créer le compteur atomique pour ce client
			AtomicInteger clientCount = this.createdChannelCounts.get(receptionPortURI);
			if (clientCount == null) {
				clientCount = new AtomicInteger(0);
				AtomicInteger old = this.createdChannelCounts.putIfAbsent(receptionPortURI, clientCount);
				if (old != null)
					clientCount = old;
			}

			int quota = quotaFor(ci.rc);
			// Si un autre thread incremente le counter entre notre get and notre
			// compareAndSet, le compareAndSet va fail donc on doit réesayer
			while (true) {
				int current = clientCount.get();
				if (quota > 0 && current >= quota) {
					// Quota dépassé : on annule la création du canal
					this.channels.remove(channel, fresh);
					throw new ChannelQuotaExceededException(
							"quota exceeded for " + receptionPortURI + " (" + ci.rc + "): " + current + "/" + quota);
				}
				if (clientCount.compareAndSet(current, current + 1)) {
					break; // incrément effectué
				}
			}
		} catch (ChannelQuotaExceededException e) {
			throw e;
		} catch (Exception e) {
			// En cas d'erreur inattendue, on nettoie
			this.channels.remove(channel, fresh);
			throw new RuntimeException(e);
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
			this.traceMessage("Ignoring late publication on " + channel + " from " + publisherReceptionPortURI
					+ " (broker stopping)\n");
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
			this.receptionQueue.offer(new PublishEnvelope(publisherReceptionPortURI, channel, message,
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
				if (env == null)
					continue;

				Channel c = this.channels.get(env.channel);
				if (c == null) {
					this.markPublicationCompleted(env.channel);
					continue;
				}

				AtomicInteger matchedRecipients = new AtomicInteger(0);
				List<Future<?>> futures = new ArrayList<>();
				
				// Les maj des subscriptions ne seront pas forcément visibles en temps réel pdt l'iter
				for (SubscriptionInfo si : c.subscriptions.values()) {
					// Chaque env est une tâche
					futures.add(this.filterParallelExecutor.submit(() -> {
						try {
							MessageFilterI f = si.filter;
							boolean matched = f == null || f.match(env.message);
							this.traceMessage("filter channel=" + env.channel + " recipient="
									+ si.client.clientReceivingInboundURI + " matched=" + matched + "\n");
							if (matched) {
								matchedRecipients.incrementAndGet();
								// Op potentiellement bloquante
								this.deliveryQueue
										.put(DeliveryEnvelope.delivery(env.channel, env.message, si.client.toClient));
							}
						} catch (Exception e) {
							e.printStackTrace();
						}
					}));
				}

				// Att la fin des tâches
				for (Future<?> f : futures) {
					try {
						f.get(); // bloque
					} catch (ExecutionException e) {
					} catch (InterruptedException e) {
						Thread.currentThread().interrupt();
						// Cancel les tâches
						for (Future<?> remaining : futures) {
							remaining.cancel(true);
						}
						return;
					}
				}

				int matched = matchedRecipients.get();
				if (matched == 0) {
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
						this.traceMessage(
								"deliver channel=" + env.channel + " to=" + env.recipient.getPortURI() + "\n");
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
		Channel removed = this.channels.remove(channel);
		if (removed == null) {
			return;
		}
		String creator = removed.creatorReceptionPortURI;
		if (creator != null) {
			AtomicInteger cnt = this.createdChannelCounts.get(creator);
			if (cnt != null) {
				int newVal = cnt.decrementAndGet();
				if (newVal <= 0) {
					this.createdChannelCounts.remove(creator);
				}
			}
		}
		removed.subscriptions.clear();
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

			for (ClientInfo ci : this.registeredClients.values()) {
				if (ci.toClient != null) {
					try {
						if (ci.toClient.connected()) {
							this.doPortDisconnection(ci.toClient.getPortURI());
						}
					} catch (Exception ignore) {
					}
					try {
						if (ci.toClient.isPublished())
							ci.toClient.unpublishPort();
					} catch (Exception ignore) {
					}
					try {
						ci.toClient.destroyPort();
					} catch (Exception ignore) {
					}
				}
			}
			this.registeredClients.clear();
			this.channels.clear();
			this.createdChannelCounts.clear();
		} catch (Exception e) {
			e.printStackTrace();
		}
		super.shutdown();
	}
}
