package fr.sorbonne_u.cps.pubsub.plugins;

import java.util.ArrayList;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;
import fr.sorbonne_u.cps.pubsub.plugins.interfaces.PrivilegedClientI;
import fr.sorbonne_u.cps.pubsub.system.broker.PrivilegedClientConnector;
import fr.sorbonne_u.cps.pubsub.system.ports.PrivilegedClientOutboundPort;

public class PrivilegedClientPlugin extends AbstractPlugin implements PrivilegedClientI {
	private static final long serialVersionUID = 1L;

	protected PrivilegedClientOutboundPort privOut;
	protected String privOutURI;
	protected String brokerPrivilegedInboundURI;
	protected String receptionPortURI;
	protected RegistrationPlugin registrationPlugin;

	protected static Throwable peel(Throwable t) {
		Throwable cur = t;
		while (cur != null) {
			if (cur instanceof java.util.concurrent.ExecutionException || cur instanceof java.rmi.RemoteException
					|| cur instanceof RuntimeException) {
				Throwable next = cur.getCause();
				if (next != null && next != cur) {
					cur = next;
					continue;
				}
			}
			break;
		}
		return cur == null ? t : cur;
	}

	protected static <T extends Throwable> T findCause(Throwable t, Class<T> clazz) {
		Throwable cur = t;
		while (cur != null) {
			if (clazz.isInstance(cur)) {
				return clazz.cast(cur);
			}
			cur = cur.getCause();
		}
		return null;
	}

	public void setBrokerPrivilegedInboundURI(String uri) {
		this.brokerPrivilegedInboundURI = uri;
	}

	public void setReceptionPortURI(String uri) {
		this.receptionPortURI = uri;
	}

	public void setRegistrationPlugin(RegistrationPlugin registrationPlugin) {
		this.registrationPlugin = registrationPlugin;
	}

	public PrivilegedClientCI getPrivilegedClientServicesReference() {
		return this.privOut;
	}

	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addRequiredInterface(PrivilegedClientCI.class);
		this.privOutURI = AbstractPort.generatePortURI();
		this.privOut = new PrivilegedClientOutboundPort(this.privOutURI, owner);
		this.privOut.publishPort();
	}

	@Override
	public void initialise() throws Exception {
		super.initialise();
	}

	@Override
	public void finalise() throws Exception {
		try {
			if (this.privOut != null && this.privOut.connected()) {
				this.getOwner().doPortDisconnection(this.privOut.getPortURI());
			}
		} catch (Exception ignore) {
		}
		super.finalise();
	}

	@Override
	public void uninstall() throws Exception {
		try {
			if (this.privOut != null && this.privOut.connected()) {
				this.getOwner().doPortDisconnection(this.privOut.getPortURI());
			}
			if (this.privOut != null) {
				this.privOut.unpublishPort();
				this.privOut.destroyPort();
			}
		} finally {
			this.removeRequiredInterface(PrivilegedClientCI.class);
		}
		super.uninstall();
	}

	protected void ensureRegistrationPlugin() throws UnknownClientException {
		if (this.registrationPlugin == null) {
			throw new UnknownClientException("registration plugin not set in PrivilegedClientPlugin");
		}
	}

	protected void ensureRegistered() throws UnknownClientException {
		this.ensureRegistrationPlugin();
		if (!this.registrationPlugin.registered()) {
			throw new UnknownClientException("client not registered: " + this.receptionPortURI);
		}
	}

	protected String resolvePrivilegedInboundURI() throws UnknownClientException {
		if (this.brokerPrivilegedInboundURI != null && !this.brokerPrivilegedInboundURI.isEmpty()) {
			return this.brokerPrivilegedInboundURI;
		}
		this.ensureRegistrationPlugin();
		String uri = this.registrationPlugin.getBrokerPrivilegedInboundURI();
		if (uri == null || uri.isEmpty()) {
			throw new UnknownClientException("no broker privileged URI available; register first");
		}
		return uri;
	}

	protected void ensureConnected() throws UnknownClientException {
		String targetURI = this.resolvePrivilegedInboundURI();
		try {
			if (this.privOut.connected()) {
				String currentTarget = this.privOut.getServerPortURI();
				if (targetURI.equals(currentTarget)) {
					return;
				}
				this.getOwner().doPortDisconnection(this.privOut.getPortURI());
			}
			this.getOwner().doPortConnection(this.privOut.getPortURI(), targetURI,
					PrivilegedClientConnector.class.getCanonicalName());
			this.brokerPrivilegedInboundURI = targetURI;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public boolean channelExist(String channel) {
		try {
			return this.registrationPlugin != null && this.registrationPlugin.channelExist(channel);
		} catch (Exception e) {
			return false;
		}
	}

	@Override
	public boolean channelQuotaReached() throws UnknownClientException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			return this.privOut.channelQuotaReached(this.receptionPortURI);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null)
				throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	public boolean hasCreatedChannel(String channel) throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			return this.privOut.hasCreatedChannel(this.receptionPortURI, channel);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null)
				throw uce;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null)
				throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	@Override
	public void createChannel(String channel)
			throws UnknownClientException, AlreadyExistingChannelException, ChannelQuotaExceededException {
		this.createChannel(channel, ".*");
	}

	public void createChannel(String channel, String authorisedUsers)
			throws UnknownClientException, AlreadyExistingChannelException, ChannelQuotaExceededException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			this.privOut.createChannel(this.receptionPortURI, channel, authorisedUsers);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (AlreadyExistingChannelException | ChannelQuotaExceededException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			AlreadyExistingChannelException aec = findCause(root, AlreadyExistingChannelException.class);
			if (aec != null)
				throw aec;
			ChannelQuotaExceededException cqe = findCause(root, ChannelQuotaExceededException.class);
			if (cqe != null)
				throw cqe;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null)
				throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	public void modifyAuthorisedUsers(String channel, String authorisedUsers)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			this.privOut.modifyAuthorisedUsers(this.receptionPortURI, channel, authorisedUsers);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null)
				throw uce;
			UnauthorisedClientException uae = findCause(root, UnauthorisedClientException.class);
			if (uae != null)
				throw uae;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null)
				throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	@Override
	public void destroyChannel(String channel) throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			this.privOut.destroyChannel(this.receptionPortURI, channel);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null)
				throw uce;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null)
				throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	@Override
	public void destroyChannelNow(String channel) throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			this.privOut.destroyChannelNow(this.receptionPortURI, channel);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null)
				throw uce;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null)
				throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	public void publish(String channel, MessageI message)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			if (!this.registrationPlugin.channelAuthorised(channel)) {
				throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
			}
			this.privOut.publish(this.receptionPortURI, channel, message);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null)
				throw uce;
			UnauthorisedClientException uae = findCause(root, UnauthorisedClientException.class);
			if (uae != null)
				throw uae;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null)
				throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	public void publish(String channel, ArrayList<MessageI> messages)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			if (!this.registrationPlugin.channelAuthorised(channel)) {
				throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
			}
			this.privOut.publish(this.receptionPortURI, channel, messages);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null)
				throw uce;
			UnauthorisedClientException uae = findCause(root, UnauthorisedClientException.class);
			if (uae != null)
				throw uae;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null)
				throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}
}
