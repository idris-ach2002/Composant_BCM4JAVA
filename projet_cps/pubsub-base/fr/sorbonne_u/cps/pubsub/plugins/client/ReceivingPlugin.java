package fr.sorbonne_u.cps.pubsub.plugins.client;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.interfaces.ClientSubscriptionI;

/**
 * The class <code>ReceivingPlugin</code> documents the role played by this type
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
public class ReceivingPlugin extends AbstractPlugin implements ClientSubscriptionI {
	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;
	/**
	 * Attribute storing the executor index associated with this instance.
	 */
	protected int executorIndex = 0;

	/**
	 * The interface <code>MessageHandlerI</code> documents the role played by this type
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
	public interface MessageHandlerI {
		/**
		 * Execute the <code>handle</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param channel	the channel used by this operation.
		 * @param msg	the msg used by this operation.
		 * @throws Exception	if the operation cannot be completed.
		 */
		void handle(String channel, MessageI msg) throws Exception;
	}

	/**
	 * The class <code>MessageEntry</code> documents the role played by this type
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
	public static final class MessageEntry {
		/**
		 * Attribute storing the channel associated with this instance.
		 */
		public final String channel;
		/**
		 * Attribute storing the message associated with this instance.
		 */
		public final MessageI message;

		/**
		 * Create an instance of <code>MessageEntry</code>.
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
		 */
		public MessageEntry(String channel, MessageI message) {
			this.channel = channel;
			this.message = message;
		}
	}

	/**
	 * The class <code>MessageReservation</code> documents the role played by this type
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
	protected static final class MessageReservation {
		/**
		 * Attribute storing the future associated with this instance.
		 */
		final CompletableFuture<MessageI> future = new CompletableFuture<MessageI>();
	}

	/**
	 * The class <code>ChannelMailbox</code> documents the role played by this type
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
	protected static final class ChannelMailbox {
		/**
		 * Attribute storing the reservations associated with this instance.
		 */
		final ArrayDeque<MessageReservation> reservations = new ArrayDeque<MessageReservation>();
	}

	/**
	 * Attribute storing the receiving inbound uri associated with this instance.
	 */
	protected String receivingInboundURI;
	/**
	 * Attribute storing the receiving inbound port associated with this instance.
	 */
	protected AbstractInboundPort receivingInboundPort;

	/**
	 * Attribute storing the reception port uri associated with this instance.
	 */
	protected String receptionPortURI;
	/**
	 * Attribute storing the registration plugin associated with this instance.
	 */
	protected RegistrationPlugin registrationPlugin;

	/**
	 * Attribute storing the string associated with this instance.
	 */
	protected final ConcurrentHashMap<String, ChannelMailbox> mailboxes =
			new ConcurrentHashMap<String, ChannelMailbox>();

	/**
	 * Attribute storing the message handler associated with this instance.
	 */
	protected volatile MessageHandlerI messageHandler;

	/**
	 * Execute the <code>trace</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param msg	the msg used by this operation.
	 */
	protected void trace(String msg) {
		try {
			if (this.getOwner() != null) {
				this.getOwner().traceMessage("[ReceivingPlugin] " + msg + "\n");
			}
		} catch (Exception e) {
		}
	}

	/**
	 * Implementation of the inherited <code>installOn</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param owner	the owner used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addOfferedInterface(ReceivingCI.class);
	}

	/**
	 * Implementation of the inherited <code>initialise</code> operation.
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
	public void initialise() throws Exception {
		super.initialise();

		this.receivingInboundURI = fr.sorbonne_u.components.AbstractPort.generatePortURI();
		this.receptionPortURI = this.receivingInboundURI;

		this.receivingInboundPort =
				new ClientInboundPortForPlugin(
						this.receivingInboundURI,
						this.getOwner(),
						this.getPluginURI(),
						this,
						this.executorIndex);
		this.receivingInboundPort.publishPort();
	}

	/**
	 * Implementation of the inherited <code>uninstall</code> operation.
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
	public void uninstall() throws Exception {
		try {
			if (this.receivingInboundPort != null && this.receivingInboundPort.isPublished()) {
				this.receivingInboundPort.unpublishPort();
			}
		} finally {
			try {
				if (this.receivingInboundPort != null) {
					this.receivingInboundPort.destroyPort();
				}
			} finally {
				this.removeOfferedInterface(ReceivingCI.class);
				this.receivingInboundPort = null;
				super.uninstall();
			}
		}
	}

	/**
	 * Execute the <code>setRegistrationPlugin</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param registrationPlugin	the registration plugin used by this operation.
	 */
	public void setRegistrationPlugin(RegistrationPlugin registrationPlugin) {
		this.registrationPlugin = registrationPlugin;
	}

	/**
	 * Execute the <code>setMessageHandler</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param handler	the handler used by this operation.
	 */
	public void setMessageHandler(MessageHandlerI handler) {
		this.messageHandler = handler;
	}

	/**
	 * Return the get receiving inbound port uri value computed by this operation.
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
	public String getReceivingInboundPortURI() {
		return this.receivingInboundURI;
	}

	/**
	 * Return the get reception port uri value computed by this operation.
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
	public String getReceptionPortURI() {
		return this.receptionPortURI;
	}
	
	/**
	 * Execute the <code>setExecutorIndex</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param index	the index used by this operation.
	 */
	public void setExecutorIndex(int index) {
		executorIndex = index;
	}

	/**
	 * Return the mailbox for value computed by this operation.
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
	protected ChannelMailbox mailboxFor(String channel) {
		ChannelMailbox mb = this.mailboxes.get(channel);
		if (mb == null) {
			ChannelMailbox fresh = new ChannelMailbox();
			ChannelMailbox previous = this.mailboxes.putIfAbsent(channel, fresh);
			mb = previous == null ? fresh : previous;
		}
		return mb;
	}

	/**
	 * Execute the <code>ensureRegistrationRef</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	protected void ensureRegistrationRef() {
		if (this.registrationPlugin == null) {
			throw new IllegalStateException("ReceivingPlugin: RegistrationPlugin reference not set.");
		}
	}

	/**
	 * Execute the <code>ensureRegistered</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected void ensureRegistered() throws UnknownClientException {
		ensureRegistrationRef();
		try {
			if (!this.registrationPlugin.registered()) {
				throw new UnknownClientException("Client not registered: " + this.receptionPortURI);
			}
		} catch (UnknownClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Execute the <code>ensureSubscribed</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
	protected void ensureSubscribed(String channel)
	throws UnknownClientException, UnknownChannelException, NotSubscribedChannelException {
		ensureRegistered();
		if (!channelExist(channel)) {
			throw new UnknownChannelException(channel);
		}
		try {
			if (!this.registrationPlugin.subscribed(channel)) {
				throw new NotSubscribedChannelException(channel);
			}
		} catch (UnknownChannelException e) {
			throw e;
		} catch (NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>channelExist</code> operation.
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
	@Override
	public boolean channelExist(String channel) {
		try {
			ensureRegistered();
			return this.registrationPlugin.channelExist(channel);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>channelAuthorised</code> operation.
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
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	@Override
	public boolean channelAuthorised(String channel) throws UnknownClientException, UnknownChannelException {
		ensureRegistered();
		try {
			return this.registrationPlugin.channelAuthorised(channel);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>subscribed</code> operation.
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
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	@Override
	public boolean subscribed(String channel) throws UnknownClientException, UnknownChannelException {
		ensureRegistered();
		try {
			return this.registrationPlugin.subscribed(channel);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>subscribe</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param filter	the filter used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	@Override
	public void subscribe(String channel, MessageFilterI filter)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		ensureRegistered();
		try {
			this.registrationPlugin.subscribe(channel, filter);
		} catch (UnknownChannelException | UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>unsubscribe</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
	@Override
	public void unsubscribe(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException, NotSubscribedChannelException {
		ensureRegistered();
		try {
			this.registrationPlugin.unsubscribe(channel);
		} catch (UnknownChannelException | UnauthorisedClientException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>modifyFilter</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param filter	the filter used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
	@Override
	public void modifyFilter(String channel, MessageFilterI filter)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException, NotSubscribedChannelException {
		ensureRegistered();
		try {
			this.registrationPlugin.modifyFilter(channel, filter);
		} catch (UnknownChannelException | UnauthorisedClientException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}


	/**
	 * Implementation of the inherited <code>waitForNextMessage</code> operation.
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
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
	@Override
	public MessageI waitForNextMessage(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException,
			NotSubscribedChannelException {
		MessageReservation reservation = this.reserveMessage(channel);
		try {
			return reservation.future.get();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>waitForNextMessage</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param d	the d used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
	@Override
	public MessageI waitForNextMessage(String channel, Duration d)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException,
			NotSubscribedChannelException {
		Objects.requireNonNull(d);
		MessageReservation reservation = this.reserveMessage(channel);
		try {
			return reservation.future.get(d.toMillis(), TimeUnit.MILLISECONDS);
		} catch (TimeoutException e) {
			boolean removed = this.cancelReservation(channel, reservation);
			if (!removed && reservation.future.isDone()) {
				try {
					return reservation.future.get();
				} catch (Exception ex) {
					throw new RuntimeException(ex);
				}
			}
			return null;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>getNextMessage</code> operation.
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
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
	@Override
	public Future<MessageI> getNextMessage(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException,
			NotSubscribedChannelException {
		return this.reserveMessage(channel).future;
	}

	/**
	 * Return the reserve message value computed by this operation.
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
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
	protected MessageReservation reserveMessage(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException,
			NotSubscribedChannelException {
		ensureSubscribed(channel);
		MessageReservation reservation = new MessageReservation();
		ChannelMailbox mailbox = this.mailboxFor(channel);
		synchronized (mailbox) {
			mailbox.reservations.addLast(reservation);
		}
		this.trace("reserveMessage channel=" + channel + " waiting=" + mailbox.reservations.size());
		return reservation;
	}

	/**
	 * Return the cancel reservation value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param reservation	the reservation used by this operation.
	 * @return	the result produced by this operation.
	 */
	protected boolean cancelReservation(String channel, MessageReservation reservation) {
		ChannelMailbox mailbox = this.mailboxes.get(channel);
		if (mailbox == null) {
			return false;
		}
		synchronized (mailbox) {
			if (reservation.future.isDone()) {
				return false;
			}
			return mailbox.reservations.remove(reservation);
		}
	}

	/**
	 * Execute the <code>receive</code> operation.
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
	 */
	public void receive(String channel, MessageI message) {
	    this.trace("receive channel=" + channel + " payload=" +
	        String.valueOf(message == null ? null : message.getPayload()));

	    ChannelMailbox mailbox = this.mailboxFor(channel);
	    MessageReservation reservation = null;

	    synchronized (mailbox) {
	        if (!mailbox.reservations.isEmpty()) {
	            reservation = mailbox.reservations.pollFirst();
	        }
	    }

	    if (reservation != null) {
	    	this.trace("complete reserved future on channel=" + channel);
	    	reservation.future.complete(message);
	    	return;
	    }

	    MessageHandlerI h = this.messageHandler;
	    if (h != null) {
	        try {
	            h.handle(channel, message);
	        } catch (Exception e) {
	            e.printStackTrace();
	        }
	    } else {
	    	this.trace("message dropped on channel=" + channel
	    			+ " (no waiting reservation and no handler)");
	    }
	}

	/**
	 * Execute the <code>receive</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 */
	public void receive(String channel, MessageI[] messages) {
		if (messages == null) return;
		for (MessageI m : messages) {
			receive(channel, m);
		}
	}
}
