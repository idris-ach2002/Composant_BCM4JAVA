package fr.sorbonne_u.cps.pubsub.plugins.client;

import java.rmi.RemoteException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.plugins.interfaces.PrivilegedClientI;
import fr.sorbonne_u.cps.pubsub.system.broker.PublishingConnector;
import fr.sorbonne_u.cps.pubsub.system.ports.ClientOutboundPort;

public class PrivilegedClientPlugin extends AbstractPlugin implements PrivilegedClientI {

	private static final long serialVersionUID = 1L;
	private static final int MAX_CHANNELS = 5;

	private RegistrationCI registration_outbound_port;

	// canal -> utilisateurs autorisés
	protected final Map<String, Set<String>> createdChannels = new HashMap<>();

	private void setRegistrationOutboundPort(RegistrationCI port) {
		this.registration_outbound_port = port;
	}

	protected String getClientURI() {
		return this.getOwner().getReflectionInboundPortURI();
	}

	protected void checkRegistered() throws UnknownClientException, RemoteException {
		if (!getRegistrationPort().registered(getClientURI())) {
			throw new UnknownClientException(getClientURI());
		}
	}

	protected void checkChannelExists(String channel) throws UnknownChannelException {

		if (!getRegistrationPort().channelExists(channel)) {
			throw new UnknownChannelException(channel);
		}
	}

	protected Set<String> parseUsers(String users) {
		if (users == null || users.isBlank()) {
			return new HashSet<>();
		}
		return Arrays.stream(users.split(",")).map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toSet());
	}

	protected void checkOwnership(String channel) throws UnauthorisedClientException {
		if (!createdChannels.containsKey(channel)) {
			throw new UnauthorisedClientException(getClientURI());
		}
	}

	// -------------------------------------------------------------------------
	// Life cycle
	// -------------------------------------------------------------------------

	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addRequiredInterface(PrivilegedClientCI.class);

		this.pubOutURI = AbstractPort.generatePortURI();
		this.pubOut = new ClientOutboundPort(this.pubOutURI, owner);
		this.pubOut.publishPort();
	}

	@Override
	public void initialise() throws Exception {
		if (this.brokerPublishingInboundURI == null || this.brokerPublishingInboundURI.isEmpty()) {
			throw new IllegalStateException(
					"brokerPublishingInboundURI must be set before installing PublicationPlugin");
		}
		this.getOwner().doPortConnection(
				this.pubOut.getPortURI(),
				this.brokerPublishingInboundURI,
				PublishingConnector.class.getCanonicalName());
		this.connected = true;
		super.initialise();
	}

	@Override
	public void finalise() throws Exception {
		try {
			if (this.connected) {
				this.getOwner().doPortDisconnection(this.pubOut.getPortURI());
			}
		} catch (Exception ignore) {
		}
		super.finalise();
	}

	@Override
	public void uninstall() throws Exception {
		try {
			this.pubOut.unpublishPort();
			this.pubOut.destroyPort();
		} finally {
			this.removeRequiredInterface(PublishingCI.class);
		}
		super.uninstall();
	}

	@Override
	public synchronized boolean hasCreatedChannel(String channel)
			throws UnknownClientException, UnknownChannelException {

		checkRegistered();
		checkChannelExists(channel);

		return createdChannels.containsKey(channel);
	}

	@Override
	public synchronized boolean channelQuotaReached() throws UnknownClientException {

		checkRegistered();
		return createdChannels.size() >= MAX_CHANNELS;
	}

	@Override
	public synchronized void createChannel(String channel, String authorisedUsers)
			throws UnknownClientException, AlreadyExistingChannelException, ChannelQuotaExceededException {

		checkRegistered();

		if (registration_outbound_port.channelExists(channel)) {
			throw new AlreadyExistingChannelException(channel);
		}

		if (channelQuotaReached()) {
			throw new ChannelQuotaExceededException(getClientURI());
		}

		// Demande création via service broker
		createChannel(channel, authorisedUsers);

		Set<String> users = parseUsers(authorisedUsers);
		users.add(getClientURI());

		createdChannels.put(channel, users);
	}

	@Override
	public synchronized boolean isAuthorisedUser(String channel, String uri)
			throws UnknownClientException, UnknownChannelException {

		checkRegistered();
		checkChannelExists(channel);

		Set<String> users = createdChannels.get(channel);
		return users != null && users.contains(uri);
	}

	@Override
	public synchronized void modifyAuthorisedUser(String channel, String authorisedUsers)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {

		checkRegistered();
		checkChannelExists(channel);
		checkOwnership(channel);

		Set<String> users = parseUsers(authorisedUsers);
		users.add(getClientURI());

		createdChannels.put(channel, users);
	}

	@Override
	public synchronized void destroyChannel(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {

		checkRegistered();
		checkChannelExists(channel);
		checkOwnership(channel);

		createdChannels.remove(channel);
	}

	@Override
	public void destroyChannelNow(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {

		destroyChannel(channel);
	}
}