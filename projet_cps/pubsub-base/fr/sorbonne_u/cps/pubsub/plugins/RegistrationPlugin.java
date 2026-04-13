package fr.sorbonne_u.cps.pubsub.plugins;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.interfaces.ClientRegistrationI;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBrokerPortURIs;
import fr.sorbonne_u.cps.pubsub.system.broker.RegistrationConnector;
import fr.sorbonne_u.cps.pubsub.system.ports.RegistrationOutboundPort;

/**
 * Client-side plug-in that encapsulates the connection to the broker
 * registration inbound port (RegistrationCI).
 */
public class RegistrationPlugin extends AbstractPlugin implements ClientRegistrationI {
	private static final long serialVersionUID = 1L;

	// Outbound port towards broker registration.
	protected RegistrationOutboundPort regOut;
	protected String regOutURI;

	// Client identity on the pub/sub system.
	protected String receptionPortURI; // URI of the client's ReceivingCI inbound port.
	protected RegistrationClass currentClass;
	protected boolean isRegistered;
	protected String brokerPublishingInboundURI; // returned by broker on register/modify
	protected String brokerRegistrationInboundURI;

	// -------------------------------------------------------------------------
	// Configuration helpers (component -> plug-in)
	// -------------------------------------------------------------------------

	/** Set the ReceivingCI inbound port URI that will identify this client. */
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

	/** URI of broker PublishingCI inbound port returned by {@link #register}. */
	public String getBrokerPublishingInboundURI() {
		return this.brokerPublishingInboundURI;
	}

	/** Expose the RegistrationCI reference (outbound port) to other plug-ins. */
	public RegistrationCI getRegistrationServicesReference() {
		return this.regOut;
	}

	// -------------------------------------------------------------------------
	// Life cycle
	// -------------------------------------------------------------------------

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
		this.getOwner().doPortConnection(this.regOut.getPortURI(), regURI,
				RegistrationConnector.class.getCanonicalName());
		super.initialise();
	}

	@Override
	public void finalise() throws Exception {
		try {
			// Déconnecter uniquement si le port existe et est connecté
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
			// S'assurer que le port est déconnecté avant de le dépublier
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
	// -------------------------------------------------------------------------
	// ClientRegistrationI
	// -------------------------------------------------------------------------

	@Override
	public boolean registered() {
		return this.isRegistered;
	}

	@Override
	public boolean registered(RegistrationClass rc) throws UnknownClientException {
		if (!this.isRegistered) {
			throw new UnknownClientException("client not registered yet");
		}
		return this.currentClass == rc;
	}

	@Override
	public void register(RegistrationClass rc) throws AlreadyRegisteredException {
		if (this.receptionPortURI == null || this.receptionPortURI.isEmpty()) {
			throw new IllegalStateException("Reception port URI must be set before register().");
		}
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
		if (!this.isRegistered) {
			throw new UnknownClientException("client not registered yet");
		}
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
		if (!this.isRegistered) {
			throw new UnknownClientException("client not registered yet");
		}
		try {
			this.regOut.unregister(this.receptionPortURI);
			this.isRegistered = false;
			this.currentClass = null;
			this.brokerPublishingInboundURI = null;
		} catch (UnknownIdentifierException e) {
			// Broker does not know this client anymore.
			this.isRegistered = false;
			this.currentClass = null;
			this.brokerPublishingInboundURI = null;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}
}
