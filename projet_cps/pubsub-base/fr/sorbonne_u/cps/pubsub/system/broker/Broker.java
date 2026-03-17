package fr.sorbonne_u.cps.pubsub.system.broker;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Pattern;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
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
@RequiredInterfaces(required = { ReceivingCI.class })
public class Broker extends AbstractComponent {
	public static final int NB_DEFAULT_CHANNELS = 5;
	public static final String BROKER_REG_URI = "broker_registration_inbound_port_uri";
	public static final String BROKER_PUB_URI = "broker_publishing_inbound_port_uri";
	public static final String BROKER_PRIV_URI = "broker_privileged_inbound_port_uri";

	/** Pool receiving asynchronous publish requests from clients. */
	public static final String POOL_PUBLISH_URI = "publishing_pool";
	/** Pool applying message filters. */
	public static final String POOL_FILTER_URI = "filters_pool";
	/** Pool delivering messages to subscribers. */
	public static final String POOL_RECEIVE_URI = "receiving_pool";

	protected static final int DEFAULT_STANDARD_QUOTA = 5;
	protected static final int DEFAULT_PREMIUM_QUOTA = 10;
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

		PublishEnvelope(
				String publisherReceptionPortURI,
				String channel,
				MessageI message,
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
		final ArrayList<BrokerOutBoundPort> recipients;

		DeliveryEnvelope(String channel, MessageI message, ArrayList<BrokerOutBoundPort> recipients) {
			this.channel = channel;
			this.message = message;
			this.recipients = recipients;
		}
	}

	protected static final class ClientInfo {
		final String clientReceivingInboundURI;
		RegistrationClass rc;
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
		final HashMap<String, SubscriptionInfo> subscriptions;
		String authorisedUsersRegularExpression;
		Pattern authorisedUsersPattern;
		boolean acceptingPublications;
		boolean destroyWhenEmpty;
		int pendingMessages;

		Channel(String name, String creatorReceptionPortURI, String authorisedUsersRegularExpression) {
			this.name = name;
			this.creatorReceptionPortURI = creatorReceptionPortURI;
			this.subscriptions = new HashMap<String, SubscriptionInfo>();
			this.acceptingPublications = true;
			this.destroyWhenEmpty = false;
			this.pendingMessages = 0;
			this.setAuthorisedUsers(authorisedUsersRegularExpression);
		}

		void setAuthorisedUsers(String regex) {
			this.authorisedUsersRegularExpression =
					(regex == null || regex.isEmpty()) ? ".*" : regex;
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

	protected final ReentrantReadWriteLock stateLock;
	protected final HashMap<String, ClientInfo> registeredClients;
	protected final HashMap<String, Channel> channels;
	protected final HashMap<String, Integer> createdChannelCounts;

	protected final BlockingQueue<PublishEnvelope> receptionQueue;
	protected final BlockingQueue<PublishEnvelope> filteringQueue;
	protected final BlockingQueue<DeliveryEnvelope> deliveryQueue;

	protected final int publishExecutorIndex;
	protected final int filterExecutorIndex;
	protected final int receiveExecutorIndex;

	protected final BrokerInBoundPort registrationIn;
	protected final BrokerPublishingInboundPort publishingIn;
	protected final BrokerPrivilegedInboundPort privilegedIn;

	protected Broker() throws Exception {
		this(
				DEFAULT_STANDARD_QUOTA,
				DEFAULT_PREMIUM_QUOTA,
				DEFAULT_PUBLISH_THREADS,
				DEFAULT_FILTER_THREADS,
				DEFAULT_RECEIVE_THREADS);
	}

	protected Broker(int stdChannelQuota, int premiumChannelQuota) throws Exception {
		this(
				stdChannelQuota,
				premiumChannelQuota,
				DEFAULT_PUBLISH_THREADS,
				DEFAULT_FILTER_THREADS,
				DEFAULT_RECEIVE_THREADS);
	}

	protected Broker(
			int stdChannelQuota,
			int premiumChannelQuota,
			int publishThreads,
			int filterThreads,
			int receiveThreads) throws Exception {
		super(1, 0);

		this.standardChannelQuota = stdChannelQuota;
		this.premiumChannelQuota = premiumChannelQuota;

		this.stateLock = new ReentrantReadWriteLock(true);
		this.registeredClients = new HashMap<String, ClientInfo>();
		this.channels = new HashMap<String, Channel>();
		this.createdChannelCounts = new HashMap<String, Integer>();

		this.receptionQueue = new LinkedBlockingQueue<PublishEnvelope>();
		this.filteringQueue = new LinkedBlockingQueue<PublishEnvelope>();
		this.deliveryQueue = new LinkedBlockingQueue<DeliveryEnvelope>();

		this.createNewExecutorService(POOL_PUBLISH_URI, publishThreads, false);
		this.createNewExecutorService(POOL_FILTER_URI, filterThreads, false);
		this.createNewExecutorService(POOL_RECEIVE_URI, receiveThreads, false);
		this.publishExecutorIndex = this.getExecutorServiceIndex(POOL_PUBLISH_URI);
		this.filterExecutorIndex = this.getExecutorServiceIndex(POOL_FILTER_URI);
		this.receiveExecutorIndex = this.getExecutorServiceIndex(POOL_RECEIVE_URI);

		for (int i = 0; i < NB_DEFAULT_CHANNELS; i++) {
			String name = "channel" + i;
			this.channels.put(name, new Channel(name, null, ".*"));
		}

		this.registrationIn = new BrokerInBoundPort(BROKER_REG_URI, this);
		this.registrationIn.publishPort();

		this.publishingIn = new BrokerPublishingInboundPort(BROKER_PUB_URI, this.publishExecutorIndex, this);
		this.publishingIn.publishPort();

		this.privilegedIn = new BrokerPrivilegedInboundPort(BROKER_PRIV_URI, this.publishExecutorIndex, this);
		this.privilegedIn.publishPort();

		this.getTracer().setTitle(this.getClass().getSimpleName());
		this.getTracer().setRelativePosition(1, 0);
		this.toggleTracing();
		this.traceMessage(
				"Broker started. Reg=" + BROKER_REG_URI
				+ " Pub=" + BROKER_PUB_URI
				+ " Priv=" + BROKER_PRIV_URI + "\n");
	}

	// -------------------------------------------------------------------------
	// Registration services (synchronous)
	// -------------------------------------------------------------------------

	public boolean registered(String receptionPortURI) {
		this.stateLock.readLock().lock();
		try {
			return this.registeredClients.containsKey(receptionPortURI);
		} finally {
			this.stateLock.readLock().unlock();
		}
	}

	public synchronized boolean registered(String receptionPortURI, RegistrationClass rc) throws UnknownIdentifierException {
		try {
			ClientInfo ci = this.registeredClients.get(receptionPortURI);
			if (ci == null) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			return ci.rc == rc;
		}catch(Exception e) {
			throw new RuntimeException(e.getMessage(), e);
		}
	}

	public synchronized String register(String receptionPortURI, RegistrationClass rc)
	throws AlreadyRegisteredException {
		if (receptionPortURI == null || receptionPortURI.isEmpty()) {
			throw new IllegalArgumentException("receptionPortURI must not be null or empty");
		}

		try {
			if (this.registeredClients.containsKey(receptionPortURI)) {
				throw new AlreadyRegisteredException(receptionPortURI);
			}

			BrokerOutBoundPort out = new BrokerOutBoundPort(AbstractPort.generatePortURI(), this);
			out.publishPort();
			this.doPortConnection(
					out.getPortURI(),
					receptionPortURI,
					ReceivingConnector.class.getCanonicalName());

			this.registeredClients.put(receptionPortURI, new ClientInfo(receptionPortURI, rc, out));
			this.traceMessage("Registered: " + receptionPortURI + " (" + rc + ")\n");
			return rc == RegistrationClass.FREE ? BROKER_PUB_URI : BROKER_PRIV_URI;
		} catch (AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	public synchronized String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
	throws UnknownIdentifierException, AlreadyRegisteredException {
			ClientInfo ci = this.registeredClients.get(receptionPortURI);
			if (ci == null) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			if (ci.rc == rc) {
				throw new AlreadyRegisteredException(receptionPortURI);
			}
			ci.rc = rc;
			return rc == RegistrationClass.FREE ? BROKER_PUB_URI : BROKER_PRIV_URI;
	}

	public void unregister(String receptionPortURI) throws UnknownIdentifierException {
		this.stateLock.writeLock().lock();
		try {
			ClientInfo ci = this.registeredClients.remove(receptionPortURI);
			if (ci == null) {
				throw new UnknownIdentifierException(receptionPortURI);
			}

			for (Channel c : this.channels.values()) {
				c.subscriptions.remove(receptionPortURI);
			}

			ArrayList<String> createdChannels = new ArrayList<String>();
			for (Map.Entry<String, Channel> e : this.channels.entrySet()) {
				Channel c = e.getValue();
				if (receptionPortURI.equals(c.creatorReceptionPortURI)) {
					createdChannels.add(e.getKey());
				}
			}
			for (String channel : createdChannels) {
				this.forceDestroyChannelLocally(channel);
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
			this.stateLock.writeLock().unlock();
		}
	}

	public boolean channelExist(String channel) {
		this.stateLock.readLock().lock();
		try {
			return this.channels.containsKey(channel);
		} finally {
			this.stateLock.readLock().unlock();
		}
	}

	public boolean channelAuthorised(String receptionPortURI, String channel)
	throws UnknownIdentifierException, UnknownChannelException {
		this.stateLock.readLock().lock();
		try {
			if (!this.registeredClients.containsKey(receptionPortURI)) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			Channel c = this.channels.get(channel);
			if (c == null) {
				throw new UnknownChannelException(channel);
			}
			return c.isAuthorised(receptionPortURI);
		} finally {
			this.stateLock.readLock().unlock();
		}
	}

	public boolean subscribed(String receptionPortURI, String channel)
	throws UnknownIdentifierException, UnknownChannelException {
		this.stateLock.readLock().lock();
		try {
			if (!this.registeredClients.containsKey(receptionPortURI)) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			Channel c = this.channels.get(channel);
			if (c == null) {
				throw new UnknownChannelException(channel);
			}
			return c.subscriptions.containsKey(receptionPortURI);
		} finally {
			this.stateLock.readLock().unlock();
		}
	}

	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.stateLock.writeLock().lock();
		try {
			ClientInfo ci = this.registeredClients.get(receptionPortURI);
			if (ci == null) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			Channel c = this.channels.get(channel);
			if (c == null) {
				throw new UnknownChannelException(channel);
			}
			if (!c.acceptingPublications) {
				throw new UnknownChannelException(channel);
			}
			if (!c.isAuthorised(receptionPortURI)) {
				throw new UnauthorisedClientException(receptionPortURI + " not authorised on " + channel);
			}
			c.subscriptions.put(receptionPortURI, new SubscriptionInfo(ci, filter));
		} finally {
			this.stateLock.writeLock().unlock();
		}
	}

	public void unsubscribe(String receptionPortURI, String channel)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException,
			   NotSubscribedChannelException {
		this.stateLock.writeLock().lock();
		try {
			if (!this.registeredClients.containsKey(receptionPortURI)) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			Channel c = this.channels.get(channel);
			if (c == null) {
				throw new UnknownChannelException(channel);
			}
			if (!c.isAuthorised(receptionPortURI)) {
				throw new UnauthorisedClientException(receptionPortURI + " not authorised on " + channel);
			}
			if (c.subscriptions.remove(receptionPortURI) == null) {
				throw new NotSubscribedChannelException(channel);
			}
		} finally {
			this.stateLock.writeLock().unlock();
		}
	}

	public boolean modifyFilter(String receptionPortURI, String channel, MessageFilterI filter)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException,
			   NotSubscribedChannelException {
		this.stateLock.writeLock().lock();
		try {
			if (!this.registeredClients.containsKey(receptionPortURI)) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			Channel c = this.channels.get(channel);
			if (c == null) {
				throw new UnknownChannelException(channel);
			}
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
			this.stateLock.writeLock().unlock();
		}
	}

	// -------------------------------------------------------------------------
	// Privileged services (synchronous)
	// -------------------------------------------------------------------------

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

	public boolean hasCreatedChannel(String receptionPortURI, String channel)
	throws UnknownIdentifierException, UnknownChannelException {
		this.stateLock.readLock().lock();
		try {
			if (!this.registeredClients.containsKey(receptionPortURI)) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			Channel c = this.channels.get(channel);
			if (c == null) {
				throw new UnknownChannelException(channel);
			}
			return receptionPortURI.equals(c.creatorReceptionPortURI);
		} finally {
			this.stateLock.readLock().unlock();
		}
	}

	public boolean channelQuotaReached(String receptionPortURI) throws UnknownIdentifierException {
		this.stateLock.readLock().lock();
		try {
			ClientInfo ci = this.registeredClients.get(receptionPortURI);
			if (ci == null) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			int quota = this.quotaFor(ci.rc);
			if (quota <= 0) {
				return true;
			}
			int current = this.createdChannelCounts.containsKey(receptionPortURI)
					? this.createdChannelCounts.get(receptionPortURI) : 0;
			return current >= quota;
		} finally {
			this.stateLock.readLock().unlock();
		}
	}

	public void createChannel(String receptionPortURI, String channel, String authorisedUsers)
	throws UnknownIdentifierException, AlreadyExistingChannelException,
			   ChannelQuotaExceededException {
		this.stateLock.writeLock().lock();
		try {
			ClientInfo ci = this.registeredClients.get(receptionPortURI);
			if (ci == null) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			if (ci.rc == RegistrationClass.FREE) {
				throw new UnknownIdentifierException("FREE clients cannot create channels: " + receptionPortURI);
			}
			if (this.channels.containsKey(channel)) {
				throw new AlreadyExistingChannelException(channel);
			}
			int quota = this.quotaFor(ci.rc);
			int current = this.createdChannelCounts.containsKey(receptionPortURI)
					? this.createdChannelCounts.get(receptionPortURI) : 0;
			if (quota > 0 && current >= quota) {
				throw new ChannelQuotaExceededException(
						"quota exceeded for " + receptionPortURI + " (" + ci.rc + "): "
						+ current + "/" + quota);
			}
			this.channels.put(channel, new Channel(channel, receptionPortURI, authorisedUsers));
			this.createdChannelCounts.put(receptionPortURI, current + 1);
		} finally {
			this.stateLock.writeLock().unlock();
		}
	}

	public boolean isAuthorisedUser(String channel, String uri)
	throws UnknownChannelException {
		this.stateLock.readLock().lock();
		try {
			Channel c = this.channels.get(channel);
			if (c == null) {
				throw new UnknownChannelException(channel);
			}
			return c.isAuthorised(uri);
		} finally {
			this.stateLock.readLock().unlock();
		}
	}

	public void modifyAuthorisedUsers(String receptionPortURI, String channel, String authorisedUsers)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.stateLock.writeLock().lock();
		try {
			if (!this.registeredClients.containsKey(receptionPortURI)) {
				throw new UnknownIdentifierException(receptionPortURI);
			}
			Channel c = this.channels.get(channel);
			if (c == null) {
				throw new UnknownChannelException(channel);
			}
			if (c.creatorReceptionPortURI == null || !receptionPortURI.equals(c.creatorReceptionPortURI)) {
				throw new UnauthorisedClientException(receptionPortURI + " is not creator of " + channel);
			}
			c.setAuthorisedUsers(authorisedUsers);
		} finally {
			this.stateLock.writeLock().unlock();
		}
	}

	public void removeAuthorisedUsers(String receptionPortURI, String channel, String regularExpression)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.modifyAuthorisedUsers(receptionPortURI, channel, regularExpression);
	}

	public void destroyChannel(String receptionPortURI, String channel)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.stateLock.writeLock().lock();
		try {
			this.markChannelClosingUnderWriteLock(receptionPortURI, channel);
		} finally {
			this.stateLock.writeLock().unlock();
		}
		this.cleanupIfDrained(channel);
	}

	public void destroyChannelNow(String receptionPortURI, String channel)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.stateLock.writeLock().lock();
		try {
			this.checkChannelCreatorUnderWriteLock(receptionPortURI, channel);
			this.forceDestroyChannelLocally(channel);
		} finally {
			this.stateLock.writeLock().unlock();
		}
		this.purgeQueuesForChannel(channel);
	}

	// -------------------------------------------------------------------------
	// Publishing services (asynchronous pipeline)
	// -------------------------------------------------------------------------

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

	public void asyncPublishAndNotify(
			String publisherReceptionPortURI,
			String channel,
			MessageI message,
			String abnormalNotificationInboundPortURI)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublication(
				publisherReceptionPortURI,
				channel,
				message,
				abnormalNotificationInboundPortURI);
	}

	public void asyncPublishAndNotify(
			String publisherReceptionPortURI,
			String channel,
			ArrayList<MessageI> messages,
			String abnormalNotificationInboundPortURI)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (messages == null || messages.isEmpty()) {
			return;
		}
		for (MessageI m : messages) {
			this.enqueuePublication(
					publisherReceptionPortURI,
					channel,
					m,
					abnormalNotificationInboundPortURI);
		}
	}

	protected void enqueuePublication(
			String publisherReceptionPortURI,
			String channel,
			MessageI message,
			String abnormalNotificationInboundPortURI)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.stateLock.writeLock().lock();
		try {
			if (!this.registeredClients.containsKey(publisherReceptionPortURI)) {
				throw new UnknownIdentifierException(publisherReceptionPortURI);
			}
			Channel c = this.channels.get(channel);
			if (c == null || !c.acceptingPublications) {
				throw new UnknownChannelException(channel);
			}
			if (!c.isAuthorised(publisherReceptionPortURI)) {
				throw new UnauthorisedClientException(
						publisherReceptionPortURI + " not authorised on " + channel);
			}
			c.pendingMessages += 1;
			this.receptionQueue.offer(new PublishEnvelope(
					publisherReceptionPortURI,
					channel,
					message,
					abnormalNotificationInboundPortURI));
		} finally {
			this.stateLock.writeLock().unlock();
		}
		this.scheduleReceptionWorker();
	}

	protected void scheduleReceptionWorker() {
		try {
			this.runTask(this.publishExecutorIndex, o -> {
				try {
					((Broker) o).receptionWorker();
				} catch (Exception e) {
					e.printStackTrace();
				}
			});
		} catch (Exception e) {
			e.printStackTrace();
		}
	}

	protected void scheduleFilteringWorker() {
		try {
			this.runTask(this.filterExecutorIndex, o -> {
				try {
					((Broker) o).filteringWorker();
				} catch (Exception e) {
					e.printStackTrace();
				}
			});
		} catch (Exception e) {
			e.printStackTrace();
		}
	}

	protected void scheduleDeliveryWorker() {
		try {
			this.runTask(this.receiveExecutorIndex, o -> {
				try {
					((Broker) o).deliveryWorker();
				} catch (Exception e) {
					e.printStackTrace();
				}
			});
		} catch (Exception e) {
			e.printStackTrace();
		}
	}

	protected void receptionWorker() {
		PublishEnvelope env;
		while ((env = this.receptionQueue.poll()) != null) {
			this.filteringQueue.offer(env);
			this.scheduleFilteringWorker();
		}
	}

	protected void filteringWorker() {
		PublishEnvelope env;
		while ((env = this.filteringQueue.poll()) != null) {
			ArrayList<SubscriptionInfo> snapshot = new ArrayList<SubscriptionInfo>();
			boolean deliverable = true;

			this.stateLock.readLock().lock();
			try {
				Channel c = this.channels.get(env.channel);
				if (c == null || !c.acceptingPublications && c.destroyWhenEmpty) {
					deliverable = false;
				} else {
					snapshot.addAll(c.subscriptions.values());
				}
			} finally {
				this.stateLock.readLock().unlock();
			}

			if (!deliverable) {
				this.markPublicationCompleted(env.channel);
				continue;
			}

			ArrayList<BrokerOutBoundPort> recipients = new ArrayList<BrokerOutBoundPort>();
			for (SubscriptionInfo si : snapshot) {
				try {
					if (si.filter == null || si.filter.match(env.message)) {
						recipients.add(si.client.toClient);
					}
				} catch (Exception e) {
					e.printStackTrace();
				}
			}

			if (recipients.isEmpty()) {
				this.markPublicationCompleted(env.channel);
			} else {
				this.deliveryQueue.offer(new DeliveryEnvelope(env.channel, env.message, recipients));
				this.scheduleDeliveryWorker();
			}
		}
	}

	protected void deliveryWorker() {
		DeliveryEnvelope env;
		while ((env = this.deliveryQueue.poll()) != null) {
			boolean stillDeliverable;
			this.stateLock.readLock().lock();
			try {
				Channel c = this.channels.get(env.channel);
				stillDeliverable = c != null && !(c.destroyWhenEmpty && !c.acceptingPublications);
			} finally {
				this.stateLock.readLock().unlock();
			}

			if (stillDeliverable) {
				for (BrokerOutBoundPort p : env.recipients) {
					try {
						p.receive(env.channel, env.message);
					} catch (Exception e) {
						e.printStackTrace();
					}
				}
			}
			this.markPublicationCompleted(env.channel);
		}
	}

	protected void markPublicationCompleted(String channel) {
		this.stateLock.writeLock().lock();
		try {
			Channel c = this.channels.get(channel);
			if (c == null) {
				return;
			}
			if (c.pendingMessages > 0) {
				c.pendingMessages -= 1;
			}
		} finally {
			this.stateLock.writeLock().unlock();
		}
		this.cleanupIfDrained(channel);
	}

	protected void cleanupIfDrained(String channel) {
		this.stateLock.writeLock().lock();
		try {
			Channel c = this.channels.get(channel);
			if (c == null) {
				return;
			}
			if (c.destroyWhenEmpty && c.pendingMessages <= 0) {
				this.forceDestroyChannelLocally(channel);
			}
		} finally {
			this.stateLock.writeLock().unlock();
		}
	}

	protected void purgeQueuesForChannel(String channel) {
		this.receptionQueue.removeIf(env -> channel.equals(env.channel));
		this.filteringQueue.removeIf(env -> channel.equals(env.channel));
		this.deliveryQueue.removeIf(env -> channel.equals(env.channel));
	}

	protected void checkChannelCreatorUnderWriteLock(String receptionPortURI, String channel)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		if (!this.registeredClients.containsKey(receptionPortURI)) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		Channel c = this.channels.get(channel);
		if (c == null) {
			throw new UnknownChannelException(channel);
		}
		if (c.creatorReceptionPortURI == null || !receptionPortURI.equals(c.creatorReceptionPortURI)) {
			throw new UnauthorisedClientException(receptionPortURI + " is not creator of " + channel);
		}
	}

	protected void markChannelClosingUnderWriteLock(String receptionPortURI, String channel)
	throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.checkChannelCreatorUnderWriteLock(receptionPortURI, channel);
		Channel c = this.channels.get(channel);
		c.acceptingPublications = false;
		c.destroyWhenEmpty = true;
	}

	protected void forceDestroyChannelLocally(String channel) {
		Channel removed = this.channels.remove(channel);
		if (removed == null) {
			return;
		}
		if (removed.creatorReceptionPortURI != null) {
			Integer current = this.createdChannelCounts.get(removed.creatorReceptionPortURI);
			if (current != null) {
				if (current.intValue() <= 1) {
					this.createdChannelCounts.remove(removed.creatorReceptionPortURI);
				} else {
					this.createdChannelCounts.put(
							removed.creatorReceptionPortURI,
							Integer.valueOf(current.intValue() - 1));
				}
			}
		}
	}

	@Override
	public synchronized void shutdown()
	throws fr.sorbonne_u.components.exceptions.ComponentShutdownException {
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

			this.stateLock.writeLock().lock();
			try {
				for (ClientInfo ci : this.registeredClients.values()) {
					if (ci.toClient != null) {
						try {
							if (ci.toClient.connected()) {
								this.doPortDisconnection(ci.toClient.getPortURI());
							}
						} catch (Exception ignore) { }
						try { if (ci.toClient.isPublished()) ci.toClient.unpublishPort(); } catch (Exception ignore) { }
						try { ci.toClient.destroyPort(); } catch (Exception ignore) { }
					}
				}
				this.registeredClients.clear();
				this.channels.clear();
				this.createdChannelCounts.clear();
			} finally {
				this.stateLock.writeLock().unlock();
			}
		} catch (Exception e) {
			e.printStackTrace();
		}
		super.shutdown();
	}
}
