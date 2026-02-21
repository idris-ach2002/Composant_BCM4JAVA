package fr.sorbonne_u.cps.meteo.composants.plugins.client;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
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

/**
 * Receiving plug-in: inbound ReceivingCI + subscription services using RegistrationCI.
 *
 * Important:
 * - messageHandler is volatile => visibility across BCM service threads
 * - single blocking inbox (no "ghost queue" never filled)
 * - per-channel buffers for hasPendingMessage(channel)
 */
public class ReceivingPlugin extends AbstractPlugin implements ClientSubscriptionI {

	private static final long serialVersionUID = 1L;

	// ---- Types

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

	// ---- State

	protected String receivingInboundURI;
	protected AbstractInboundPort receivingInboundPort;

	protected String receptionPortURI; // the client "identifier" used by broker: inbound ReceivingCI URI
	protected RegistrationCI registration;

	// One inbox for "waitForNextMessage"
	protected final BlockingQueue<MessageEntry> inbox = new LinkedBlockingQueue<>();

	// Per-channel queues for hasPendingMessage(channel)
	protected final ConcurrentHashMap<String, ConcurrentLinkedQueue<MessageI>> perChannel =
			new ConcurrentHashMap<>();

	// Visibility bug fix: used by service thread (handleRequest) + execute thread
	protected volatile MessageHandlerI messageHandler;

	// ---- Plug-in life cycle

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
				this.receivingInboundPort = null;
				super.uninstall();
			}
		}
	}

	// ---- Wiring helpers

	public void setRegistrationServicesReference(RegistrationCI reg) {
		this.registration = reg;
	}

	public void setMessageHandler(MessageHandlerI handler) {
		this.messageHandler = handler; // volatile write
	}

	public String getReceivingInboundPortURI() {
		return this.receivingInboundURI;
	}

	public String getReceptionPortURI() {
		return this.receptionPortURI;
	}

	// ---- ClientSubscriptionI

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
			// any remote/connector issue => surface it
			throw new RuntimeException(e);
		}
	}

	@Override
	public boolean channelExist(String channel) {
		try {
			ensureRegistered();
		} catch (UnknownClientException e) {
			e.printStackTrace();
		}
		try {
			return this.registration.channelExists(channel);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public boolean channelAuthorised(String channel) throws UnknownClientException, UnknownChannelException {
		// Audit 1: no ACL, only existence + registration
		ensureRegistered();
		if (!channelExist(channel)) throw new UnknownChannelException(channel);
		return true;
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
			throws UnknownClientException, UnknownChannelException {

		ensureRegistered();
		try {
			this.registration.subscribe(this.receptionPortURI, channel, filter);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void unsubscribe(String channel)
			throws UnknownClientException, UnknownChannelException, NotSubscribedChannelException {

		ensureRegistered();
		try {
			this.registration.unsubscribe(this.receptionPortURI, channel);
		} catch (UnknownChannelException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void modifyFilter(String channel, MessageFilterI filter)
			throws UnknownClientException, UnknownChannelException, NotSubscribedChannelException {

		ensureRegistered();
		try {
			 this.registration.modifyFilter(this.receptionPortURI, channel, filter);
		} catch (UnknownChannelException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	public boolean hasPendingMessages() {
		return !this.inbox.isEmpty();
	}

	public boolean hasPendingMessages(String channel) throws UnknownClientException, UnknownChannelException {
		ensureRegistered();
		if (!channelExist(channel)) throw new UnknownChannelException(channel);
		ConcurrentLinkedQueue<MessageI> q = this.perChannel.get(channel);
		return q != null && !q.isEmpty();
	}

	public MessageEntry waitForNextMessage() throws InterruptedException {
		return this.inbox.take();
	}

	public MessageEntry waitForNextMessage(Duration d) throws InterruptedException {
		Objects.requireNonNull(d);
		long ms = d.toMillis();
		MessageEntry e = this.inbox.poll(ms, TimeUnit.MILLISECONDS);
		return e;
	}

	@Override
	public MessageI waitForNextMessage(String channel)
			throws UnknownClientException, UnknownChannelException {

		ensureRegistered();
		if (!channelExist(channel)) throw new UnknownChannelException(channel);

		while (true) {
			ConcurrentLinkedQueue<MessageI> q = this.perChannel.get(channel);
			if (q != null) {
				MessageI m = q.poll();
				if (m != null) return m;
			}
			// wait for something to arrive then retry
			try {
				this.inbox.take();
			} catch (InterruptedException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
		}
	}

	@Override
	public MessageI waitForNextMessage(String channel, Duration d)
			throws UnknownClientException, UnknownChannelException {

		ensureRegistered();
		if (!channelExist(channel)) throw new UnknownChannelException(channel);

		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(d.toMillis());

		while (System.nanoTime() < deadline) {
			ConcurrentLinkedQueue<MessageI> q = this.perChannel.get(channel);
			if (q != null) {
				MessageI m = q.poll();
				if (m != null) return m;
			}
			long remaining = deadline - System.nanoTime();
			if (remaining <= 0) break;

			try {
				this.inbox.poll(remaining, TimeUnit.NANOSECONDS);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
		}
		return null;
	}

	// ---- Called by inbound port (ReceivingCI) via handleRequest

	public void receive(String channel, MessageI message) {
		// store
		this.inbox.offer(new MessageEntry(channel, message));
		this.perChannel.computeIfAbsent(channel, k -> new ConcurrentLinkedQueue<>()).offer(message);

		// process
		MessageHandlerI h = this.messageHandler; // volatile read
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

	@Override
	public Future<MessageI> getNextMessage(String channel) throws UnknownClientException, UnknownChannelException,
			UnauthorisedClientException, NotSubscribedChannelException {
		return null;
	}
}
