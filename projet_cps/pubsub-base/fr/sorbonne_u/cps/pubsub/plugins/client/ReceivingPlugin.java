package fr.sorbonne_u.cps.pubsub.plugins.client;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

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

	protected static abstract class Reservation {
		abstract void deliver(MessageI message);
	}

	protected static final class WaitingReservation extends Reservation {
		final ArrayBlockingQueue<MessageI> slot;

		WaitingReservation() {
			this.slot = new ArrayBlockingQueue<MessageI>(1);
		}

		@Override
		void deliver(MessageI message) {
			this.slot.offer(message);
		}
	}

	protected static final class FutureReservation extends Reservation {
		final CompletableFuture<MessageI> future;

		FutureReservation() {
			this.future = new CompletableFuture<MessageI>();
		}

		@Override
		void deliver(MessageI message) {
			this.future.complete(message);
		}
	}

	protected static final class ChannelMailbox {
		final ArrayDeque<Reservation> reservations;

		ChannelMailbox() {
			this.reservations = new ArrayDeque<Reservation>();
		}

		synchronized void addReservation(Reservation r) {
			this.reservations.addLast(r);
		}

		synchronized void removeReservation(Reservation r) {
			this.reservations.remove(r);
		}

		synchronized boolean hasReservation() {
			return !this.reservations.isEmpty();
		}

		synchronized boolean deliverIfReserved(MessageI message) {
			Reservation r = this.reservations.pollFirst();
			if (r == null) {
				return false;
			}
			r.deliver(message);
			return true;
		}
	}

	protected String receivingInboundURI;
	protected AbstractInboundPort receivingInboundPort;
	protected String receptionPortURI;
	protected RegistrationCI registration;

	protected final ConcurrentHashMap<String, ChannelMailbox> reservationsByChannel;

	protected volatile MessageHandlerI messageHandler;

	public ReceivingPlugin() {
		super();
		this.reservationsByChannel = new ConcurrentHashMap<String, ChannelMailbox>();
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
		return this.reservationsByChannel.computeIfAbsent(channel, k -> new ChannelMailbox());
	}

	protected void ensureRegistrationRef() {
		if (this.registration == null) {
			throw new IllegalStateException("ReceivingPlugin: RegistrationCI reference not set.");
		}
	}

	protected void ensureRegistered() throws UnknownClientException {
		this.ensureRegistrationRef();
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

	@Override
	public boolean channelExist(String channel) {
		try {
			this.ensureRegistered();
			return this.registration.channelExist(channel);
		} catch (Exception e) {
			return false;
		}
	}

	@Override
	public boolean channelAuthorised(String channel) throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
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
		this.ensureRegistered();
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
		this.ensureRegistered();
		if (!this.channelAuthorised(channel)) {
			throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
		}
		try {
			this.registration.subscribe(this.receptionPortURI, channel, filter);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void unsubscribe(String channel)
	throws UnknownClientException, UnknownChannelException,
			   UnauthorisedClientException, NotSubscribedChannelException {
		this.ensureRegistered();
		if (!this.channelAuthorised(channel)) {
			throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
		}
		try {
			this.registration.unsubscribe(this.receptionPortURI, channel);
		} catch (UnknownChannelException | NotSubscribedChannelException | UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void modifyFilter(String channel, MessageFilterI filter)
	throws UnknownClientException, UnknownChannelException,
			   UnauthorisedClientException, NotSubscribedChannelException {
		this.ensureRegistered();
		if (!this.channelAuthorised(channel)) {
			throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
		}
		try {
			this.registration.modifyFilter(this.receptionPortURI, channel, filter);
		} catch (UnknownChannelException | NotSubscribedChannelException | UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}


	@Override
	public MessageI waitForNextMessage(String channel)
	throws UnknownClientException, UnknownChannelException,
			   UnauthorisedClientException, NotSubscribedChannelException {
		this.ensureReservationPreconditions(channel);
		WaitingReservation r = new WaitingReservation();
		ChannelMailbox mailbox = this.mailboxFor(channel);
		mailbox.addReservation(r);
		try {
			return r.slot.take();
		} catch (InterruptedException e) {
			mailbox.removeReservation(r);
			Thread.currentThread().interrupt();
			return null;
		}
	}

	@Override
	public MessageI waitForNextMessage(String channel, Duration d)
	throws UnknownClientException, UnknownChannelException,
			   UnauthorisedClientException, NotSubscribedChannelException {
		Objects.requireNonNull(d);
		this.ensureReservationPreconditions(channel);
		WaitingReservation r = new WaitingReservation();
		ChannelMailbox mailbox = this.mailboxFor(channel);
		mailbox.addReservation(r);
		try {
			MessageI m = r.slot.poll(d.toMillis(), TimeUnit.MILLISECONDS);
			if (m == null) {
				mailbox.removeReservation(r);
			}
			return m;
		} catch (InterruptedException e) {
			mailbox.removeReservation(r);
			Thread.currentThread().interrupt();
			return null;
		}
	}

	@Override
	public Future<MessageI> getNextMessage(String channel)
	throws UnknownClientException, UnknownChannelException,
			   UnauthorisedClientException, NotSubscribedChannelException {
		this.ensureReservationPreconditions(channel);
		FutureReservation r = new FutureReservation();
		this.mailboxFor(channel).addReservation(r);
		return r.future;
	}

	protected void ensureReservationPreconditions(String channel)
	throws UnknownClientException, UnknownChannelException,
			   UnauthorisedClientException, NotSubscribedChannelException {
		this.ensureRegistered();
		if (!this.channelExist(channel)) {
			throw new UnknownChannelException(channel);
		}
		if (!this.channelAuthorised(channel)) {
			throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
		}
		if (!this.subscribed(channel)) {
			throw new NotSubscribedChannelException(channel);
		}
	}

	public void receive(String channel, MessageI message) {
		ChannelMailbox mailbox = this.mailboxFor(channel);
		if (mailbox.deliverIfReserved(message)) {
			return;
		}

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
			this.receive(channel, m);
		}
	}
}
