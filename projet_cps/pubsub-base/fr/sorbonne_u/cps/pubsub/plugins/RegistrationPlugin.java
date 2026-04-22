package fr.sorbonne_u.cps.pubsub.plugins;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.interfaces.ClientRegistrationI;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;
import fr.sorbonne_u.cps.pubsub.system.broker.RegistrationConnector;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBrokerPortURIs;
import fr.sorbonne_u.cps.pubsub.system.ports.RegistrationOutboundPort;

public class RegistrationPlugin extends AbstractPlugin implements ClientRegistrationI {
	private static final long serialVersionUID = 1L;

	protected RegistrationOutboundPort regOut;
	protected String regOutURI;
	protected String receptionPortURI;
	protected RegistrationClass currentClass;
	protected boolean isRegistered;
	protected String brokerPublishingInboundURI;
	protected String brokerRegistrationInboundURI;

	public void setReceptionPortURI(String receptionPortURI) {
		this.receptionPortURI = receptionPortURI;
	}

	public String getReceptionPortURI() {
		return this.receptionPortURI;
	}

	public void setBrokerRegistrationInboundURI(String brokerRegistrationInboundURI) {
		this.brokerRegistrationInboundURI = brokerRegistrationInboundURI;
	}

	public String getBrokerRegistrationInboundURI() {
		return this.brokerRegistrationInboundURI;
	}

	public String getBrokerPublishingInboundURI() {
		if (this.brokerPublishingInboundURI != null && !this.brokerPublishingInboundURI.isEmpty()) {
			return this.brokerPublishingInboundURI;
		}
		return DistributedBrokerPortURIs.localPublishingPortURI();
	}

	public String getBrokerPrivilegedInboundURI() {
		return DistributedBrokerPortURIs.localPrivilegedPortURI();
	}

	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addRequiredInterface(RegistrationCI.class);
		this.regOutURI = AbstractPort.generatePortURI();
		this.regOut = new RegistrationOutboundPort(this.regOutURI, owner);
		this.regOut.publishPort();
	}

	@Override
	public void initialise() throws Exception {
		String regURI = this.brokerRegistrationInboundURI;
		if (regURI == null || regURI.isEmpty()) {
			regURI = DistributedBrokerPortURIs.localRegistrationPortURI();
		}
		if (regURI == null || regURI.isEmpty()) {
			regURI = Broker.registrationPortURI();
		}
		this.brokerRegistrationInboundURI = regURI;
		this.getOwner().doPortConnection(
				this.regOut.getPortURI(),
				regURI,
				RegistrationConnector.class.getCanonicalName());
		super.initialise();
	}

	@Override
	public void finalise() throws Exception {
		try {
			if (this.regOut != null && this.regOut.connected()) {
				this.getOwner().doPortDisconnection(this.regOut.getPortURI());
			}
		} catch (Exception ignore) {
		}
		super.finalise();
	}

	@Override
	public void uninstall() throws Exception {
		try {
			if (this.regOut != null && this.regOut.connected()) {
				this.getOwner().doPortDisconnection(this.regOut.getPortURI());
			}
			if (this.regOut != null) {
				this.regOut.unpublishPort();
				this.regOut.destroyPort();
			}
		} finally {
			this.removeRequiredInterface(RegistrationCI.class);
		}
		super.uninstall();
	}

	protected void ensureConfiguredReceptionURI() {
		if (this.receptionPortURI == null || this.receptionPortURI.isEmpty()) {
			throw new IllegalStateException("Reception port URI must be set before using RegistrationPlugin.");
		}
	}

	protected void ensureRegisteredState() throws UnknownClientException {
		if (!this.isRegistered) {
			throw new UnknownClientException("client not registered yet");
		}
	}

	@Override
	public boolean registered() {
		return this.isRegistered;
	}

	@Override
	public boolean registered(RegistrationClass rc) throws UnknownClientException {
		this.ensureRegisteredState();
		return this.currentClass == rc;
	}

	@Override
	public void register(RegistrationClass rc) throws AlreadyRegisteredException {
		this.ensureConfiguredReceptionURI();
		try {
			this.brokerPublishingInboundURI = this.regOut.register(this.receptionPortURI, rc);
			this.currentClass = rc;
			this.isRegistered = true;
		} catch (AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void modifyServiceClass(RegistrationClass rc) throws UnknownClientException, AlreadyRegisteredException {
		this.ensureRegisteredState();
		try {
			this.brokerPublishingInboundURI = this.regOut.modifyServiceClass(this.receptionPortURI, rc);
			this.currentClass = rc;
		} catch (AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void unregister() throws UnknownClientException {
		this.ensureRegisteredState();
		try {
			this.regOut.unregister(this.receptionPortURI);
		} catch (UnknownIdentifierException e) {
			// considered already removed remotely
		} catch (Exception e) {
			throw new RuntimeException(e);
		} finally {
			this.isRegistered = false;
			this.currentClass = null;
			this.brokerPublishingInboundURI = null;
		}
	}

	public boolean channelExist(String channel) throws Exception {
		return this.regOut.channelExist(channel);
	}

	public boolean channelAuthorised(String channel)
	throws UnknownClientException, UnknownChannelException {
		this.ensureRegisteredState();
		try {
			return this.regOut.channelAuthorised(this.receptionPortURI, channel);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	public boolean subscribed(String channel)
	throws UnknownClientException, UnknownChannelException {
		this.ensureRegisteredState();
		try {
			return this.regOut.subscribed(this.receptionPortURI, channel);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	public void subscribe(String channel, MessageFilterI filter)
	throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.ensureRegisteredState();
		try {
			this.regOut.subscribe(this.receptionPortURI, channel, filter);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnknownChannelException | UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	public void unsubscribe(String channel)
	throws UnknownClientException, UnknownChannelException, UnauthorisedClientException, NotSubscribedChannelException {
		this.ensureRegisteredState();
		try {
			this.regOut.unsubscribe(this.receptionPortURI, channel);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnknownChannelException | UnauthorisedClientException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	public void modifyFilter(String channel, MessageFilterI filter)
	throws UnknownClientException, UnknownChannelException, UnauthorisedClientException, NotSubscribedChannelException {
		this.ensureRegisteredState();
		try {
			this.regOut.modifyFilter(this.receptionPortURI, channel, filter);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnknownChannelException | UnauthorisedClientException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}
}
