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

/**
 * The class <code>Broker</code> documents the role played by this type
 * in the CPS component-based publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
 * <p>This type is part of the documented project sources and follows the
 * contract-oriented documentation style used by the provided interfaces.</p>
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
@OfferedInterfaces(offered = { RegistrationCI.class, PublishingCI.class, PrivilegedClientCI.class })
@RequiredInterfaces(required = { ReceivingCI.class, AbnormalTerminationNotificationCI.class })
public class Broker extends AbstractComponent {
	/**
	 * Attribute storing the nb default channels associated with this instance.
	 */
	public static final int NB_DEFAULT_CHANNELS = 5;
	/**
	 * Attribute storing the broker reg uri associated with this instance.
	 */
	public static final String BROKER_REG_URI = "broker_registration_inbound_port_uri";
	/**
	 * Attribute storing the broker pub uri associated with this instance.
	 */
	public static final String BROKER_PUB_URI = "broker_publishing_inbound_port_uri";
	/**
	 * Attribute storing the broker priv uri associated with this instance.
	 */
	public static final String BROKER_PRIV_URI = "broker_privileged_inbound_port_uri";

	/**
	 * Attribute storing the pool accept uri associated with this instance.
	 */
	public static final String POOL_ACCEPT_URI = "accepting_pool";
	/**
	 * Attribute storing the pool publish uri associated with this instance.
	 */
	public static final String POOL_PUBLISH_URI = "publishing_pool";
	/**
	 * Attribute storing the pool filter uri associated with this instance.
	 */
	public static final String POOL_FILTER_URI = "filters_pool";
	/**
	 * Attribute storing the pool receive uri associated with this instance.
	 */
	public static final String POOL_RECEIVE_URI = "receiving_pool";

	/**
	 * Attribute storing the default standard quota associated with this instance.
	 */
	protected static final int DEFAULT_STANDARD_QUOTA = 5;
	/**
	 * Attribute storing the default premium quota associated with this instance.
	 */
	protected static final int DEFAULT_PREMIUM_QUOTA = 10;
	/**
	 * Attribute storing the default accept threads associated with this instance.
	 */
	protected static final int DEFAULT_ACCEPT_THREADS = 2;
	/**
	 * Attribute storing the default publish threads associated with this instance.
	 */
	protected static final int DEFAULT_PUBLISH_THREADS = 2;
	/**
	 * Attribute storing the default filter threads associated with this instance.
	 */
	protected static final int DEFAULT_FILTER_THREADS = 4;
	/**
	 * Attribute storing the default receive threads associated with this instance.
	 */
	protected static final int DEFAULT_RECEIVE_THREADS = 6;

	/**
	 * Return the publishing port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public static String publishingPortURI() {
		return BROKER_PUB_URI;
	}

	/**
	 * Return the registration port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public static String registrationPortURI() {
		return BROKER_REG_URI;
	}

	/**
	 * Return the privileged port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public static String privilegedPortURI() {
		return BROKER_PRIV_URI;
	}

	/**
	 * The class <code>PublishEnvelope</code> documents the role played by this type
	 * in the CPS component-based publish/subscribe application.
	 *
	 * <p><strong>Description</strong></p>
	 *
	 * <p>This type is part of the documented project sources and follows the
	 * contract-oriented documentation style used by the provided interfaces.</p>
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
	protected static final class PublishEnvelope {
		/**
		 * Attribute storing the publisher reception port uri associated with this instance.
		 */
		final String publisherReceptionPortURI;
		/**
		 * Attribute storing the channel associated with this instance.
		 */
		final String channel;
		/**
		 * Attribute storing the message associated with this instance.
		 */
		final MessageI message;
		/**
		 * Attribute storing the abnormal notification inbound port uri associated with this instance.
		 */
		final String abnormalNotificationInboundPortURI;

		PublishEnvelope(String publisherReceptionPortURI, String channel, MessageI message,
				String abnormalNotificationInboundPortURI) {
			this.publisherReceptionPortURI = publisherReceptionPortURI;
			this.channel = channel;
			this.message = message;
			this.abnormalNotificationInboundPortURI = abnormalNotificationInboundPortURI;
		}
	}

	/**
	 * The class <code>DeliveryEnvelope</code> documents the role played by this type
	 * in the CPS component-based publish/subscribe application.
	 *
	 * <p><strong>Description</strong></p>
	 *
	 * <p>This type is part of the documented project sources and follows the
	 * contract-oriented documentation style used by the provided interfaces.</p>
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
	protected static final class DeliveryEnvelope {
		/**
		 * Attribute storing the channel associated with this instance.
		 */
		final String channel;
		/**
		 * Attribute storing the message associated with this instance.
		 */
		final MessageI message;
		/**
		 * Attribute storing the recipient associated with this instance.
		 */
		final BrokerOutBoundPort recipient;
		/**
		 * Attribute storing the completion marker associated with this instance.
		 */
		final boolean completionMarker;

		/**
		 * Create an instance of <code>DeliveryEnvelope</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param channel	the channel used by this operation.
		 * @param message	the message used by this operation.
		 * @param recipient	the recipient used by this operation.
		 * @param completionMarker	the completion marker used by this operation.
		 */
		private DeliveryEnvelope(String channel, MessageI message, BrokerOutBoundPort recipient,
				boolean completionMarker) {
			this.channel = channel;
			this.message = message;
			this.recipient = recipient;
			this.completionMarker = completionMarker;
		}

		/**
		 * Return the delivery value computed by this operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param channel	the channel used by this operation.
		 * @param message	the message used by this operation.
		 * @param recipient	the recipient used by this operation.
		 * @return	the result produced by this operation.
		 */
		static DeliveryEnvelope delivery(String channel, MessageI message, BrokerOutBoundPort recipient) {
			return new DeliveryEnvelope(channel, message, recipient, false);
		}

		/**
		 * Return the completion value computed by this operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param channel	the channel used by this operation.
		 * @return	the result produced by this operation.
		 */
		static DeliveryEnvelope completion(String channel) {
			return new DeliveryEnvelope(channel, null, null, true);
		}
	}

	/**
	 * The class <code>ClientInfo</code> documents the role played by this type
	 * in the CPS component-based publish/subscribe application.
	 *
	 * <p><strong>Description</strong></p>
	 *
	 * <p>This type is part of the documented project sources and follows the
	 * contract-oriented documentation style used by the provided interfaces.</p>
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
	protected static final class ClientInfo {
		/**
		 * Attribute storing the receiving inbound uri associated with this instance.
		 */
		private final String receivingInboundURI;
		/**
		 * Attribute storing the registration class associated with this instance.
		 */
		private volatile RegistrationClass registrationClass;
		/**
		 * Attribute storing the outbound port associated with this instance.
		 */
		private final BrokerOutBoundPort outboundPort;
		/**
		 * Attribute storing the created channel count associated with this instance.
		 */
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

		/**
		 * Execute the <code>setRegistrationClass</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param registrationClass	the registration class used by this operation.
		 */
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

		/**
		 * Execute the <code>decrementCreatedChannelCount</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 */
		void decrementCreatedChannelCount() {
			this.createdChannelCount.updateAndGet(current -> current > 0 ? current - 1 : 0);
		}
	}

	/**
	 * The class <code>SubscriptionInfo</code> documents the role played by this type
	 * in the CPS component-based publish/subscribe application.
	 *
	 * <p><strong>Description</strong></p>
	 *
	 * <p>This type is part of the documented project sources and follows the
	 * contract-oriented documentation style used by the provided interfaces.</p>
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
	protected static final class SubscriptionInfo {
		/**
		 * Attribute storing the client associated with this instance.
		 */
		private final ClientInfo client;
		/**
		 * Attribute storing the filter associated with this instance.
		 */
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

	/**
	 * The class <code>Channel</code> documents the role played by this type
	 * in the CPS component-based publish/subscribe application.
	 *
	 * <p><strong>Description</strong></p>
	 *
	 * <p>This type is part of the documented project sources and follows the
	 * contract-oriented documentation style used by the provided interfaces.</p>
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
	protected static final class Channel {
		/**
		 * Attribute storing the name associated with this instance.
		 */
		private final String name;
		/**
		 * Attribute storing the creator reception port uri associated with this instance.
		 */
		private final String creatorReceptionPortURI;
		/**
		 * Attribute storing the string associated with this instance.
		 */
		private final ConcurrentHashMap<String, SubscriptionInfo> subscriptions;
		/**
		 * Attribute storing the pending messages associated with this instance.
		 */
		private final AtomicInteger pendingMessages;
		/**
		 * Attribute storing the authorised users regular expression associated with this instance.
		 */
		private volatile String authorisedUsersRegularExpression;
		/**
		 * Attribute storing the authorised users pattern associated with this instance.
		 */
		private volatile Pattern authorisedUsersPattern;
		/**
		 * Attribute storing the accepting publications associated with this instance.
		 */
		private volatile boolean acceptingPublications;
		/**
		 * Attribute storing the destroy when empty associated with this instance.
		 */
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

		/**
		 * Return the get name value computed by this operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @return	the result produced by this operation.
		 */
		public String getName() {
			return this.name;
		}

		String getCreatorReceptionPortURI() {
			return this.creatorReceptionPortURI;
		}

		/**
		 * Return the get authorised users regular expression value computed by this operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @return	the result produced by this operation.
		 */
		public String getAuthorisedUsersRegularExpression() {
			return this.authorisedUsersRegularExpression;
		}

		boolean isAcceptingPublications() {
			return this.acceptingPublications;
		}

		boolean isDestroyWhenEmpty() {
			return this.destroyWhenEmpty;
		}

		/**
		 * Execute the <code>stopAcceptingAndDestroyWhenDrained</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 */
		void stopAcceptingAndDestroyWhenDrained() {
			this.acceptingPublications = false;
			this.destroyWhenEmpty = true;
		}

		/**
		 * Execute the <code>setAuthorisedUsers</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param regex	the regex used by this operation.
		 */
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

		/**
		 * Execute the <code>subscribe</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param client	the client used by this operation.
		 * @param filter	the filter used by this operation.
		 */
		void subscribe(ClientInfo client, MessageFilterI filter) {
			this.subscriptions.put(client.getReceivingInboundURI(), new SubscriptionInfo(client, filter));
		}

		boolean unsubscribe(String receptionPortURI) {
			return this.subscriptions.remove(receptionPortURI) != null;
		}

		SubscriptionInfo getSubscription(String receptionPortURI) {
			return this.subscriptions.get(receptionPortURI);
		}

		/**
		 * Execute the <code>removeSubscriptionSilently</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param receptionPortURI	the reception port uri used by this operation.
		 */
		void removeSubscriptionSilently(String receptionPortURI) {
			this.subscriptions.remove(receptionPortURI);
		}

		/**
		 * Execute the <code>clearSubscriptions</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 */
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

	/**
	 * Attribute storing the broker id associated with this instance.
	 */
	protected final String brokerId;
	/**
	 * Attribute storing the registration inbound uri associated with this instance.
	 */
	protected final String registrationInboundURI;
	/**
	 * Attribute storing the publishing inbound uri associated with this instance.
	 */
	protected final String publishingInboundURI;
	/**
	 * Attribute storing the privileged inbound uri associated with this instance.
	 */
	protected final String privilegedInboundURI;

	/**
	 * Attribute storing the standard channel quota associated with this instance.
	 */
	protected final int standardChannelQuota;
	/**
	 * Attribute storing the premium channel quota associated with this instance.
	 */
	protected final int premiumChannelQuota;
	/**
	 * Attribute storing the accept worker count associated with this instance.
	 */
	protected final int acceptWorkerCount;
	/**
	 * Attribute storing the publish worker count associated with this instance.
	 */
	protected final int publishWorkerCount;
	/**
	 * Attribute storing the filter worker count associated with this instance.
	 */
	protected final int filterWorkerCount;
	/**
	 * Attribute storing the receive worker count associated with this instance.
	 */
	protected final int receiveWorkerCount;

	/**
	 * Attribute storing the string associated with this instance.
	 */
	protected final ConcurrentHashMap<String, ClientInfo> registeredClients;
	/**
	 * Attribute storing the string associated with this instance.
	 */
	protected final ConcurrentHashMap<String, Channel> channels;

	/**
	 * Attribute storing the reception queue associated with this instance.
	 */
	protected final BlockingQueue<PublishEnvelope> receptionQueue;
	/**
	 * Attribute storing the filtering queue associated with this instance.
	 */
	protected final BlockingQueue<PublishEnvelope> filteringQueue;
	/**
	 * Attribute storing the delivery queue associated with this instance.
	 */
	protected final BlockingQueue<DeliveryEnvelope> deliveryQueue;

	/**
	 * Attribute storing the accept executor index associated with this instance.
	 */
	protected final int acceptExecutorIndex;
	/**
	 * Attribute storing the publish executor index associated with this instance.
	 */
	protected final int publishExecutorIndex;
	/**
	 * Attribute storing the filter executor index associated with this instance.
	 */
	protected final int filterExecutorIndex;
	/**
	 * Attribute storing the receive executor index associated with this instance.
	 */
	protected final int receiveExecutorIndex;
	/**
	 * Attribute storing the filter parallel executor associated with this instance.
	 */
	protected final ForkJoinPool filterParallelExecutor;
	/**
	 * Attribute storing the running associated with this instance.
	 */
	protected volatile boolean running;
	/**
	 * Attribute storing the accepting inbound publications associated with this instance.
	 */
	protected volatile boolean acceptingInboundPublications;

	/**
	 * Attribute storing the registration in associated with this instance.
	 */
	protected final BrokerInBoundPort registrationIn;
	/**
	 * Attribute storing the publishing in associated with this instance.
	 */
	protected final BrokerPublishingInboundPort publishingIn;
	/**
	 * Attribute storing the privileged in associated with this instance.
	 */
	protected final BrokerPrivilegedInboundPort privilegedIn;
	/**
	 * Attribute storing the notification port associated with this instance.
	 */
	protected final AbnormalTerminationNotificationOutboundPort notificationPort;

	/**
	 * Create an instance of <code>Broker</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected Broker() throws Exception {
		this("broker", BROKER_REG_URI, BROKER_PUB_URI, BROKER_PRIV_URI, DEFAULT_STANDARD_QUOTA, DEFAULT_PREMIUM_QUOTA,
				DEFAULT_PUBLISH_THREADS, DEFAULT_FILTER_THREADS, DEFAULT_RECEIVE_THREADS);
	}

	/**
	 * Create an instance of <code>Broker</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param stdChannelQuota	the std channel quota used by this operation.
	 * @param premiumChannelQuota	the premium channel quota used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected Broker(int stdChannelQuota, int premiumChannelQuota) throws Exception {
		this("broker", BROKER_REG_URI, BROKER_PUB_URI, BROKER_PRIV_URI, stdChannelQuota, premiumChannelQuota,
				DEFAULT_PUBLISH_THREADS, DEFAULT_FILTER_THREADS, DEFAULT_RECEIVE_THREADS);
	}

	/**
	 * Create an instance of <code>Broker</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param stdChannelQuota	the std channel quota used by this operation.
	 * @param premiumChannelQuota	the premium channel quota used by this operation.
	 * @param publishThreads	the publish threads used by this operation.
	 * @param filterThreads	the filter threads used by this operation.
	 * @param receiveThreads	the receive threads used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected Broker(int stdChannelQuota, int premiumChannelQuota, int publishThreads, int filterThreads,
			int receiveThreads) throws Exception {
		this("broker", BROKER_REG_URI, BROKER_PUB_URI, BROKER_PRIV_URI, stdChannelQuota, premiumChannelQuota,
				publishThreads, filterThreads, receiveThreads);
	}

	/**
	 * Create an instance of <code>Broker</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param brokerId	the broker id used by this operation.
	 * @param registrationInboundURI	the registration inbound uri used by this operation.
	 * @param publishingInboundURI	the publishing inbound uri used by this operation.
	 * @param privilegedInboundURI	the privileged inbound uri used by this operation.
	 * @param stdChannelQuota	the std channel quota used by this operation.
	 * @param premiumChannelQuota	the premium channel quota used by this operation.
	 * @param publishThreads	the publish threads used by this operation.
	 * @param filterThreads	the filter threads used by this operation.
	 * @param receiveThreads	the receive threads used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>start</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws ComponentStartException	if the operation cannot be completed.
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

	/**
	 * Return the quota for value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 */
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

	/**
	 * Return the registered value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @return	the result produced by this operation.
	 */
	public boolean registered(String receptionPortURI) {
		return this.registeredClients.containsKey(receptionPortURI);
	}

	/**
	 * Return the registered value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 */
	public boolean registered(String receptionPortURI, RegistrationClass rc) throws UnknownIdentifierException {
		ClientInfo client = this.getRegisteredClient(receptionPortURI);
		return client.getRegistrationClass() == rc;
	}

	/**
	 * Return the register value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 * @throws AlreadyRegisteredException	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>cleanupPort</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param port	the port used by this operation.
	 */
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

	/**
	 * Return the modify service class value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws AlreadyRegisteredException	if the operation cannot be completed.
	 */
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws UnknownIdentifierException, AlreadyRegisteredException {
		ClientInfo client = this.getRegisteredClient(receptionPortURI);
		if (client.getRegistrationClass() == rc) {
			throw new AlreadyRegisteredException(receptionPortURI);
		}
		client.setRegistrationClass(rc);
		return rc == RegistrationClass.FREE ? this.publishingInboundURI : this.privilegedInboundURI;
	}

	/**
	 * Execute the <code>unregister</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 */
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

	/**
	 * Return the channel exist value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 */
	public boolean channelExist(String channel) {
		return this.channels.containsKey(channel);
	}

	/**
	 * Return the channel authorised value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	public boolean channelAuthorised(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		this.getRegisteredClient(receptionPortURI);
		return this.getChannel(channel).isAuthorised(receptionPortURI);
	}

	/**
	 * Return the subscribed value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	public boolean subscribed(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		this.getRegisteredClient(receptionPortURI);
		return this.getChannel(channel).hasSubscription(receptionPortURI);
	}

	/**
	 * Execute the <code>subscribe</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param filter	the filter used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		ClientInfo client = this.getRegisteredClient(receptionPortURI);
		Channel targetChannel = this.getChannel(channel);
		this.ensureChannelOpenAndAuthorised(targetChannel, receptionPortURI);
		targetChannel.subscribe(client, filter);
	}

	/**
	 * Execute the <code>unsubscribe</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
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

	/**
	 * Return the modify filter value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param filter	the filter used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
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

	/**
	 * Return the has created channel value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	public boolean hasCreatedChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		this.getRegisteredClient(receptionPortURI);
		return receptionPortURI.equals(this.getChannel(channel).getCreatorReceptionPortURI());
	}

	/**
	 * Return the channel quota reached value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 */
	public boolean channelQuotaReached(String receptionPortURI) throws UnknownIdentifierException {
		ClientInfo client = this.getRegisteredClient(receptionPortURI);
		int quota = this.quotaFor(client.getRegistrationClass());
		if (quota <= 0) {
			return true;
		}
		return client.getCreatedChannelCount() >= quota;
	}

	/**
	 * Execute the <code>createChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws AlreadyExistingChannelException	if the operation cannot be completed.
	 * @throws ChannelQuotaExceededException	if the operation cannot be completed.
	 */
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

	/**
	 * Return the is authorised user value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param uri	the uri used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	public boolean isAuthorisedUser(String channel, String uri) throws UnknownChannelException {
		return this.getChannel(channel).isAuthorised(uri);
	}

	/**
	 * Execute the <code>modifyAuthorisedUsers</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	public void modifyAuthorisedUsers(String receptionPortURI, String channel, String authorisedUsers)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.getRegisteredClient(receptionPortURI);
		Channel targetChannel = this.getChannel(channel);
		this.ensureChannelCreator(targetChannel, receptionPortURI);
		targetChannel.setAuthorisedUsers(authorisedUsers);
	}

	/**
	 * Execute the <code>destroyChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	public void destroyChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		Channel targetChannel = this.getChannel(channel);
		this.checkChannelCreator(receptionPortURI, targetChannel);
		targetChannel.stopAcceptingAndDestroyWhenDrained();
		this.cleanupIfDrained(channel);
	}

	/**
	 * Execute the <code>destroyChannelNow</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	public void destroyChannelNow(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		Channel targetChannel = this.getChannel(channel);
		this.checkChannelCreator(receptionPortURI, targetChannel);
		targetChannel.stopAcceptingAndDestroyWhenDrained();
		this.forceDestroyChannelLocally(channel);
		this.purgeQueuesForChannel(channel);
	}

	/**
	 * Execute the <code>checkChannelCreator</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	protected void checkChannelCreator(String receptionPortURI, Channel channel)
			throws UnknownIdentifierException, UnauthorisedClientException {
		this.getRegisteredClient(receptionPortURI);
		this.ensureChannelCreator(channel, receptionPortURI);
	}

	/**
	 * Execute the <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param publisherReceptionPortURI	the publisher reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	public void publish(String publisherReceptionPortURI, String channel, MessageI message)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublication(publisherReceptionPortURI, channel, message, null);
	}

	/**
	 * Execute the <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param publisherReceptionPortURI	the publisher reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	public void publish(String publisherReceptionPortURI, String channel, ArrayList<MessageI> messages)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublications(publisherReceptionPortURI, channel, messages, null);
	}

	/**
	 * Execute the <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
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
	public void asyncPublishAndNotify(String publisherReceptionPortURI, String channel, MessageI message,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublication(publisherReceptionPortURI, channel, message, abnormalNotificationInboundPortURI);
	}

	/**
	 * Execute the <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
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
	public void asyncPublishAndNotify(String publisherReceptionPortURI, String channel, ArrayList<MessageI> messages,
			String abnormalNotificationInboundPortURI)
			throws UnknownIdentifierException, UnknownChannelException, UnauthorisedClientException {
		this.enqueuePublications(publisherReceptionPortURI, channel, messages, abnormalNotificationInboundPortURI);
	}

	/**
	 * Execute the <code>enqueuePublications</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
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

	/**
	 * Execute the <code>enqueuePublication</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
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

	/**
	 * Execute the <code>receptionWorkerLoop</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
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

	/**
	 * Execute the <code>filteringWorkerLoop</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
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

	/**
	 * Execute the <code>deliveryWorkerLoop</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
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

	/**
	 * Execute the <code>markPublicationCompleted</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channelName	the channel name used by this operation.
	 */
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

	/**
	 * Execute the <code>cleanupIfDrained</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channelName	the channel name used by this operation.
	 */
	protected void cleanupIfDrained(String channelName) {
		Channel channel = this.channels.get(channelName);
		if (channel == null) {
			return;
		}
		if (channel.isDestroyWhenEmpty() && channel.getPendingMessages() <= 0) {
			this.forceDestroyChannelLocally(channelName);
		}
	}

	/**
	 * Execute the <code>purgeQueuesForChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 */
	protected void purgeQueuesForChannel(String channel) {
		this.receptionQueue.removeIf(envelope -> channel.equals(envelope.channel));
		this.filteringQueue.removeIf(envelope -> channel.equals(envelope.channel));
		this.deliveryQueue.removeIf(envelope -> channel.equals(envelope.channel));
	}

	/**
	 * Execute the <code>forceDestroyChannelLocally</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channelName	the channel name used by this operation.
	 */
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

	/**
	 * Return the get registered client value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownIdentifierException	if the operation cannot be completed.
	 */
	protected ClientInfo getRegisteredClient(String receptionPortURI) throws UnknownIdentifierException {
		ClientInfo client = this.registeredClients.get(receptionPortURI);
		if (client == null) {
			throw new UnknownIdentifierException(receptionPortURI);
		}
		return client;
	}

	/**
	 * Return the get channel value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channelName	the channel name used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	protected Channel getChannel(String channelName) throws UnknownChannelException {
		Channel channel = this.channels.get(channelName);
		if (channel == null) {
			throw new UnknownChannelException(channelName);
		}
		return channel;
	}

	/**
	 * Execute the <code>ensureAuthorised</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	protected void ensureAuthorised(Channel channel, String receptionPortURI) throws UnauthorisedClientException {
		if (!channel.isAuthorised(receptionPortURI)) {
			throw new UnauthorisedClientException(receptionPortURI + " not authorised on " + channel.getName());
		}
	}

	/**
	 * Execute the <code>ensureChannelOpenAndAuthorised</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	protected void ensureChannelOpenAndAuthorised(Channel channel, String receptionPortURI)
			throws UnknownChannelException, UnauthorisedClientException {
		if (!channel.isAcceptingPublications()) {
			throw new UnknownChannelException(channel.getName());
		}
		this.ensureAuthorised(channel, receptionPortURI);
	}

	/**
	 * Execute the <code>ensureChannelCreator</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	protected void ensureChannelCreator(Channel channel, String receptionPortURI) throws UnauthorisedClientException {
		if (channel.getCreatorReceptionPortURI() == null
				|| !receptionPortURI.equals(channel.getCreatorReceptionPortURI())) {
			throw new UnauthorisedClientException(receptionPortURI + " is not creator of " + channel.getName());
		}
	}

	/**
	 * Return the find channel names created by value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @return	the result produced by this operation.
	 */
	protected List<String> findChannelNamesCreatedBy(String receptionPortURI) {
		ArrayList<String> ownedChannels = new ArrayList<String>();
		for (Channel channel : this.channels.values()) {
			if (receptionPortURI.equals(channel.getCreatorReceptionPortURI())) {
				ownedChannels.add(channel.getName());
			}
		}
		return ownedChannels;
	}

	/**
	 * Execute the <code>removeSubscriptionFromAllChannels</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 */
	protected void removeSubscriptionFromAllChannels(String receptionPortURI) {
		for (Channel channel : this.channels.values()) {
			channel.removeSubscriptionSilently(receptionPortURI);
		}
	}

	/**
	 * Execute the <code>registerOrUpdateRemoteClient</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param rc	the rc used by this operation.
	 */
	protected void registerOrUpdateRemoteClient(String receptionPortURI, RegistrationClass rc) {
		this.registeredClients.compute(receptionPortURI, (key, current) -> {
			if (current == null) {
				return new ClientInfo(receptionPortURI, rc, null);
			}
			current.setRegistrationClass(rc);
			return current;
		});
	}

	/**
	 * Execute the <code>unregisterRemoteClient</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 */
	protected void unregisterRemoteClient(String receptionPortURI) {
		this.registeredClients.remove(receptionPortURI);
		this.removeSubscriptionFromAllChannels(receptionPortURI);
	}

	/**
	 * Return the create remote channel if absent value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param creatorReceptionURI	the creator reception uri used by this operation.
	 * @param channelName	the channel name used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 * @return	the result produced by this operation.
	 */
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

	/**
	 * Execute the <code>updateRemoteAuthorisedUsersIfPresent</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channelName	the channel name used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 */
	protected void updateRemoteAuthorisedUsersIfPresent(String channelName, String authorisedUsers) {
		this.channels.computeIfPresent(channelName, (key, channel) -> {
			channel.setAuthorisedUsers(authorisedUsers);
			return channel;
		});
	}

	/**
	 * Execute the <code>markRemoteChannelDestroyWhenDrained</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channelName	the channel name used by this operation.
	 */
	protected void markRemoteChannelDestroyWhenDrained(String channelName) {
		this.channels.computeIfPresent(channelName, (key, channel) -> {
			channel.stopAcceptingAndDestroyWhenDrained();
			return channel;
		});
	}

	/**
	 * Execute the <code>enqueueRemotePublicationIfChannelOpen</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param publisherReceptionPortURI	the publisher reception port uri used by this operation.
	 * @param channelName	the channel name used by this operation.
	 * @param message	the message used by this operation.
	 */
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

	/**
	 * Implementation of the inherited <code>finalise</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public synchronized void finalise() throws Exception {
		this.acceptingInboundPublications = false;
		this.running = false;
		if (this.notificationPort.connected()) {
			this.doPortDisconnection(this.notificationPort.getPortURI());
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
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws fr.sorbonne_u.components.exceptions.ComponentShutdownException	if the operation cannot be completed.
	 */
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
