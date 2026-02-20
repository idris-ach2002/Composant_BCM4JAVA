package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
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
	public static final String BROKER_PRIVILEGED_URI = "broker_privileged_inbound_port_uri";
	public static final int MAX_CHANNELS_PER_PRIVILEGED = 10;

	public static String publishingPortURI() {
		return BROKER_PUB_URI;
	}

	public static String registrationPortURI() {
		return BROKER_REG_URI;
	}

	protected static final class ClientInfo {
		final String clientReceivingInboundURI;
		RegistrationClass rc;
		final BrokerOutBoundPort toClient;
		int ownedChannels = 0;

		ClientInfo(String clientReceivingInboundURI, RegistrationClass rc, BrokerOutBoundPort toClient) {
			this.clientReceivingInboundURI = clientReceivingInboundURI;
			this.rc = rc;
			this.toClient = toClient;
		}
	}

	protected static final class SubscriptionInfo {
		final ClientInfo client;
		MessageFilterI filter;

		SubscriptionInfo(ClientInfo client, MessageFilterI filter) {
			this.client = client;
			this.filter = filter;
		}
	}

	protected static final class Channel {
		final Map<String, SubscriptionInfo> subscriptions = new HashMap<>();
	}

	protected final Map<String, ClientInfo> registeredClients = new HashMap<>();
	protected final Map<String, Channel> channels = new HashMap<>();

	protected final BrokerInBoundPort registrationIn;
	protected final BrokerPublishingInboundPort publishingIn;

	protected final BrokerPrivilegedClientInboundPort privilegedIn;

	protected Broker() throws Exception {
		super(1, 0);

		for (int i = 0; i < NB_DEFAULT_CHANNELS; i++) {
			channels.put("channel" + i, new Channel());
		}

		this.registrationIn = new BrokerInBoundPort(BROKER_REG_URI, this);
		this.registrationIn.publishPort();

		this.publishingIn = new BrokerPublishingInboundPort(BROKER_PUB_URI, this);
		this.publishingIn.publishPort();

		this.privilegedIn = new BrokerPrivilegedClientInboundPort(
				BROKER_PRIVILEGED_URI, this);
		this.privilegedIn.publishPort();

		this.getTracer().setTitle(this.getClass().getSimpleName());
		this.getTracer().setRelativePosition(1, 0);

		this.toggleTracing();
		this.traceMessage("Broker started. Reg=" + BROKER_REG_URI + " Pub=" + BROKER_PUB_URI + "\n");
	}

	// ---------------- Registration ----------------

	public synchronized boolean registered(String receptionPortURI) {
		return registeredClients.containsKey(receptionPortURI);
	}

	public synchronized boolean registered(String receptionPortURI, RegistrationClass rc) {
		ClientInfo ci = registeredClients.get(receptionPortURI);
		return ci != null && ci.rc == rc;
	}

	public synchronized String register(String receptionPortURI, RegistrationClass rc)
			throws AlreadyRegisteredException, RemoteException {

		if (registeredClients.containsKey(receptionPortURI)) {
			throw new AlreadyRegisteredException(receptionPortURI);
		}

		final String outURI = AbstractPort.generatePortURI();
		BrokerOutBoundPort out = null;
		try {
			out = new BrokerOutBoundPort(outURI, this);
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}

		try {
			out.publishPort();
			this.doPortConnection(out.getPortURI(), receptionPortURI,
					ReceivingConnector.class.getCanonicalName());
		} catch (Exception e) {
			try {
				out.unpublishPort();
			} catch (Exception ignore) {
			}
			throw new RuntimeException(e);
		}

		registeredClients.put(receptionPortURI, new ClientInfo(receptionPortURI, rc, out));
		this.traceMessage("Registered: " + receptionPortURI + " (" + rc + ")\n");

		return BROKER_PUB_URI;
	}

	public synchronized String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws AlreadyRegisteredException {

		ClientInfo ci = registeredClients.get(receptionPortURI);
		if (ci == null) {
			// signature doesn’t allow UnknownIdentifierException => fail loud
			throw new IllegalStateException("Unknown client: " + receptionPortURI);
		}
		if (ci.rc == rc) {
			throw new AlreadyRegisteredException(receptionPortURI);
		}
		ci.rc = rc;
		return BROKER_PUB_URI;
	}

	public synchronized void unregister(String receptionPortURI) throws UnknownIdentifierException, RemoteException {
		ClientInfo ci = registeredClients.remove(receptionPortURI);
		if (ci == null)
			throw new UnknownIdentifierException(receptionPortURI);

		for (Channel c : channels.values())
			c.subscriptions.remove(receptionPortURI);

		try {
			this.doPortDisconnection(ci.toClient.getPortURI());
			ci.toClient.unpublishPort();
			ci.toClient.destroyPort();
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	// ---------------- Subscription ----------------

	public synchronized boolean channelExists(String channel) {
		return channels.containsKey(channel);
	}

	public synchronized void subscribe(String receptionPortURI, String channel, MessageFilterI filter)
			throws UnknownChannelException {

		Channel c = channels.get(channel);
		if (c == null)
			throw new UnknownChannelException(channel);

		ClientInfo ci = registeredClients.get(receptionPortURI);
		if (ci == null)
			throw new IllegalStateException("client not registered: " + receptionPortURI);

		c.subscriptions.put(receptionPortURI, new SubscriptionInfo(ci, filter));
		this.traceMessage(receptionPortURI + " subscribed to " + channel + "\n");
	}

	public synchronized boolean subscribed(String receptionPortURI, String channel)
			throws UnknownChannelException {

		Channel c = channels.get(channel);
		if (c == null)
			throw new UnknownChannelException(channel);
		return c.subscriptions.containsKey(receptionPortURI);
	}

	public synchronized void unsubscribe(String receptionPortURI, String channel)
			throws UnknownChannelException, NotSubscribedChannelException {

		Channel c = channels.get(channel);
		if (c == null)
			throw new UnknownChannelException(channel);
		if (!c.subscriptions.containsKey(receptionPortURI))
			throw new NotSubscribedChannelException(channel);

		c.subscriptions.remove(receptionPortURI);
	}

	public synchronized boolean modifyFilter(String receptionPortURI, String channel, MessageFilterI filter)
			throws UnknownChannelException, NotSubscribedChannelException {

		Channel c = channels.get(channel);
		if (c == null)
			throw new UnknownChannelException(channel);

		SubscriptionInfo s = c.subscriptions.get(receptionPortURI);
		if (s == null)
			throw new NotSubscribedChannelException(channel);

		MessageFilterI old = s.filter;
		s.filter = filter;
		return old != filter;
	}

	// ---------------- Publishing (broker receives then diffuses) ----------------

	public synchronized void publish(String publisherReceptionPortURI, String channel, MessageI message)
			throws UnknownChannelException, RemoteException {

		Channel c = channels.get(channel);
		if (c == null)
			throw new UnknownChannelException(channel);

		this.traceMessage("Broker received publish on " + channel
				+ " from=" + publisherReceptionPortURI
				+ " subs=" + c.subscriptions.size() + "\n");

		for (SubscriptionInfo s : c.subscriptions.values()) {
			try {
				boolean ok = (s.filter == null) || s.filter.match(message);
				if (ok) {
					this.traceMessage("Broker forward -> " + s.client.clientReceivingInboundURI + "\n");
					s.client.toClient.receive(channel, message);
				}
			} catch (Exception e) {
				throw new RemoteException(e.getMessage(), e);
			}
		}
	}

	public synchronized void publish(String publisherReceptionPortURI, String channel, ArrayList<MessageI> messages)
			throws UnknownChannelException, RemoteException {

		if (messages == null || messages.isEmpty())
			return;
		for (MessageI m : messages)
			publish(publisherReceptionPortURI, channel, m);
	}

	// ---------------- Privileged client ----------------------------------

	public synchronized boolean channelQuotaReached(String receptionPortURI)
			throws UnknownIdentifierException, RemoteException {

		ClientInfo ci = registeredClients.get(receptionPortURI);
		if (ci == null)
			throw new UnknownIdentifierException(receptionPortURI);

		return ci.ownedChannels >= MAX_CHANNELS_PER_PRIVILEGED;
	}

	public synchronized void createChannel(String receptionPortURI, String channel)
			throws RemoteException,
			UnknownIdentifierException,
			AlreadyExistingChannelException,
			ChannelQuotaExceededException {

		ClientInfo ci = registeredClients.get(receptionPortURI);
		if (ci == null)
			throw new UnknownIdentifierException(receptionPortURI);

		if (channels.containsKey(channel))
			throw new AlreadyExistingChannelException(channel);

		if (ci.ownedChannels >= MAX_CHANNELS_PER_PRIVILEGED)
			throw new ChannelQuotaExceededException(receptionPortURI);

		channels.put(channel, new Channel());
		ci.ownedChannels++;

		this.traceMessage("Channel created: " + channel + "\n");
	}

	public synchronized void destroyChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException,
			RemoteException,
			UnknownChannelException {
		// TODO : Normalement il faudrait programmer le delete pas le faire directement
		// !

		destroyChannelNow(receptionPortURI, channel);
	}

	public synchronized void destroyChannelNow(String receptionPortURI, String channel)
			throws UnknownIdentifierException,
			RemoteException,
			UnknownChannelException {

		ClientInfo ci = registeredClients.get(receptionPortURI);
		if (ci == null)
			throw new UnknownIdentifierException(receptionPortURI);

		Channel c = channels.get(channel);
		if (c == null)
			throw new UnknownChannelException(channel);

		if (!c.subscriptions.isEmpty())
			return; // Peut-être qu'un exception est meilleure ?

		channels.remove(channel);
		ci.ownedChannels--;
	}

	@Override
	public synchronized void shutdown() throws fr.sorbonne_u.components.exceptions.ComponentShutdownException {
		try {
			if (this.registrationIn.isPublished())
				this.registrationIn.unpublishPort();
			if (this.publishingIn.isPublished())
				this.publishingIn.unpublishPort();
			if (this.privilegedIn.isPublished())
            	this.privilegedIn.unpublishPort();
		} catch (Exception e) {
			throw new ComponentShutdownException(e.getMessage(), e);
		}
		super.shutdown();
	}
}
