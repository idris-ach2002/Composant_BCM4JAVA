package fr.sorbonne_u.cps.pubsub.plugins.client;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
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
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.plugins.interfaces.ClientSubscriptionI;

public class ReceivingPlugin extends AbstractPlugin implements ClientSubscriptionI {
	private static final long serialVersionUID = 1L;

	public interface MessageHandlerI {
		void handle(String channel, MessageI msg) throws Exception;
	}

	public static final class MessageEntry {
		public final String channel;
		public final MessageI message;

		public MessageEntry(String channel, MessageI message) {
			this.channel = channel;
			this.message = message;
		}
	}

	protected static final class MessageReservation {
		final CompletableFuture<MessageI> future = new CompletableFuture<MessageI>();
	}

	protected static final class ChannelMailbox {
		final ArrayDeque<MessageReservation> reservations = new ArrayDeque<MessageReservation>();
	}

	protected String receivingInboundURI;
	protected AbstractInboundPort receivingInboundPort;

	protected String receptionPortURI;
	protected RegistrationCI registration;

	protected final BlockingQueue<MessageEntry> passiveInbox = new LinkedBlockingQueue<MessageEntry>();
	protected final ConcurrentHashMap<String, BlockingQueue<MessageI>> passivePerChannel =
			new ConcurrentHashMap<String, BlockingQueue<MessageI>>();
	protected final ConcurrentHashMap<String, ChannelMailbox> mailboxes =
			new ConcurrentHashMap<String, ChannelMailbox>();

	protected volatile MessageHandlerI messageHandler;

	protected void trace(String msg) {
		try {
			if (this.getOwner() != null) {
				this.getOwner().traceMessage("[ReceivingPlugin] " + msg + "\n");
			}
		} catch (Exception e) {
			// ignore tracing failures
		}
	}

	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addOfferedInterface(ReceivingCI.class);
	}

	@Override
	public void initialise() throws Exception {
		super.initialise();

		this.receivingInboundURI = fr.sorbonne_u.components.AbstractPort.generatePortURI();
		this.receptionPortURI = this.receivingInboundURI;

		this.receivingInboundPort =
				new ClientInboundPortForPlugin(this.receivingInboundURI, this.getOwner(), this.getPluginURI());
		this.receivingInboundPort.publishPort();
	}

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

	public void setRegistrationServicesReference(RegistrationCI reg) {
		this.registration = reg;
	}

	public void setMessageHandler(MessageHandlerI handler) {
		this.messageHandler = handler;
	}

	public String getReceivingInboundPortURI() {
		return this.receivingInboundURI;
	}

	public String getReceptionPortURI() {
		return this.receptionPortURI;
	}

	protected ChannelMailbox mailboxFor(String channel) {
		ChannelMailbox mb = this.mailboxes.get(channel);
		if (mb == null) {
			ChannelMailbox fresh = new ChannelMailbox();
			ChannelMailbox previous = this.mailboxes.putIfAbsent(channel, fresh);
			mb = previous == null ? fresh : previous;
		}
		return mb;
	}

	protected void ensureRegistrationRef() {
		if (this.registration == null) {
			throw new IllegalStateException("ReceivingPlugin: RegistrationCI reference not set.");
		}
	}

	protected void ensureRegistered() throws UnknownClientException {
		ensureRegistrationRef();
		try {
			if (!this.registration.registered(this.receptionPortURI)) {
				throw new UnknownClientException("Client not registered: " + this.receptionPortURI);
			}
		} catch (UnknownClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	protected void ensureSubscribed(String channel)
	throws UnknownClientException, UnknownChannelException, NotSubscribedChannelException {
		ensureRegistered();
		if (!channelExist(channel)) {
			throw new UnknownChannelException(channel);
		}
		try {
			if (!this.registration.subscribed(this.receptionPortURI, channel)) {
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

	@Override
	public boolean channelExist(String channel) {
		try {
			ensureRegistered();
			return this.registration.channelExist(channel);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public boolean channelAuthorised(String channel) throws UnknownClientException, UnknownChannelException {
		ensureRegistered();
		try {
			return this.registration.channelAuthorised(this.receptionPortURI, channel);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public boolean subscribed(String channel) throws UnknownClientException, UnknownChannelException {
		ensureRegistered();
		try {
			return this.registration.subscribed(this.receptionPortURI, channel);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void subscribe(String channel, MessageFilterI filter)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		ensureRegistered();
		try {
			this.registration.subscribe(this.receptionPortURI, channel, filter);
		} catch (UnknownChannelException | UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void unsubscribe(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException, NotSubscribedChannelException {
		ensureRegistered();
		try {
			this.registration.unsubscribe(this.receptionPortURI, channel);
		} catch (UnknownChannelException | UnauthorisedClientException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void modifyFilter(String channel, MessageFilterI filter)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException, NotSubscribedChannelException {
		ensureRegistered();
		try {
			this.registration.modifyFilter(this.receptionPortURI, channel, filter);
		} catch (UnknownChannelException | UnauthorisedClientException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	public boolean hasPendingMessages() {
		return !this.passiveInbox.isEmpty();
	}

	public boolean hasPendingMessages(String channel) throws UnknownClientException, UnknownChannelException {
		ensureRegistered();
		if (!channelExist(channel)) throw new UnknownChannelException(channel);
		BlockingQueue<MessageI> q = this.passivePerChannel.get(channel);
		return q != null && !q.isEmpty();
	}

	public MessageEntry waitForNextMessage() throws InterruptedException {
		return this.passiveInbox.take();
	}

	public MessageEntry waitForNextMessage(Duration d) throws InterruptedException {
		Objects.requireNonNull(d);
		return this.passiveInbox.poll(d.toMillis(), TimeUnit.MILLISECONDS);
	}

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

	@Override
	public Future<MessageI> getNextMessage(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException,
			NotSubscribedChannelException {
		return this.reserveMessage(channel).future;
	}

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

	public void receive(String channel, MessageI message) {
		this.trace("receive channel=" + channel + " payload=" + String.valueOf(message == null ? null : message.getPayload()));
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

		this.passiveInbox.offer(new MessageEntry(channel, message));
		BlockingQueue<MessageI> q = this.passivePerChannel.get(channel);
		if (q == null) {
			BlockingQueue<MessageI> fresh = new LinkedBlockingQueue<MessageI>();
			BlockingQueue<MessageI> previous = this.passivePerChannel.putIfAbsent(channel, fresh);
			q = previous == null ? fresh : previous;
		}
		q.offer(message);
		this.trace("store passive message on channel=" + channel);

		MessageHandlerI h = this.messageHandler;
		if (h != null) {
			try {
				h.handle(channel, message);
			} catch (Exception e) {
				e.printStackTrace();
			}
		}
	}

	public void receive(String channel, MessageI[] messages) {
		if (messages == null) return;
		for (MessageI m : messages) {
			receive(channel, m);
		}
	}
}
