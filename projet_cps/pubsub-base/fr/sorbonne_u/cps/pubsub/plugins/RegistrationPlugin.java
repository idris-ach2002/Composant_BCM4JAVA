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

/**
 * The class <code>RegistrationPlugin</code> implements one component of the CPS publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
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
public class RegistrationPlugin extends AbstractPlugin implements ClientRegistrationI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Outbound port used to invoke broker registration services.
	 */
	protected RegistrationOutboundPort regOut;
	/**
	 * URI assigned to the registration outbound port.
	 */
	protected String regOutURI;
	/**
	 * Client reception URI registered at the broker.
	 */
	protected String receptionPortURI;
	/**
	 * Registration class granted to the client by the broker.
	 */
	protected RegistrationClass currentClass;
	/**
	 * Flag recording whether the client is currently registered.
	 */
	protected boolean isRegistered;
	/**
	 * Publishing inbound URI returned by the broker after registration.
	 */
	protected String brokerPublishingInboundURI;
	/**
	 * Broker registration inbound URI used for registration calls.
	 */
	protected String brokerRegistrationInboundURI;

	/**
	 * Execute the <code>setReceptionPortURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * post	{@code this.receptionPortURI == receptionPortURI}.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 */
	public void setReceptionPortURI(String receptionPortURI) {
		this.receptionPortURI = receptionPortURI;
	}

	/**
	 * Return the get reception port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.receptionPortURI}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public String getReceptionPortURI() {
		return this.receptionPortURI;
	}

	/**
	 * Execute the <code>setBrokerRegistrationInboundURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code brokerRegistrationInboundURI != null && !brokerRegistrationInboundURI.isEmpty()}
	 * post	{@code this.brokerRegistrationInboundURI == brokerRegistrationInboundURI}.
	 * </pre>
	 *
	 * @param brokerRegistrationInboundURI	the broker registration inbound uri used by this operation.
	 */
	public void setBrokerRegistrationInboundURI(String brokerRegistrationInboundURI) {
		this.brokerRegistrationInboundURI = brokerRegistrationInboundURI;
	}

	/**
	 * Return the get broker registration inbound uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.brokerRegistrationInboundURI}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public String getBrokerRegistrationInboundURI() {
		return this.brokerRegistrationInboundURI;
	}

	/**
	 * Return the get broker publishing inbound uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public String getBrokerPublishingInboundURI() {
		if (this.brokerPublishingInboundURI != null && !this.brokerPublishingInboundURI.isEmpty()) {
			return this.brokerPublishingInboundURI;
		}
		return DistributedBrokerPortURIs.localPublishingPortURI();
	}

	/**
	 * Return the get broker privileged inbound uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == DistributedBrokerPortURIs.localPrivilegedPortURI()}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public String getBrokerPrivilegedInboundURI() {
		return DistributedBrokerPortURIs.localPrivilegedPortURI();
	}

	/**
	 * Implementation of the inherited <code>installOn</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code owner != null}
	 * post	the required plug-ins and ports are installed on the component.
	 * </pre>
	 *
	 * @param owner	the owner used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addRequiredInterface(RegistrationCI.class);
		this.regOutURI = AbstractPort.generatePortURI();
		this.regOut = new RegistrationOutboundPort(this.regOutURI, owner);
		this.regOut.publishPort();
	}

	/**
	 * Implementation of the inherited <code>initialise</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.brokerRegistrationInboundURI == regURI}
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>finalise</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// component ports are disconnected.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>uninstall</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	ports owned by the plug-in are disconnected and unpublished.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>ensureConfiguredReceptionURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.receptionPortURI != null && !this.receptionPortURI.isEmpty()}.
	 * </pre>
	 *
	 */
	protected void ensureConfiguredReceptionURI() {
		if (this.receptionPortURI == null || this.receptionPortURI.isEmpty()) {
			throw new IllegalStateException("Reception port URI must be set before using RegistrationPlugin.");
		}
	}

	/**
	 * Execute the <code>ensureRegisteredState</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.isRegistered}.
	 * </pre>
	 *
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected void ensureRegisteredState() throws UnknownClientException {
		if (!this.isRegistered) {
			throw new UnknownClientException("client not registered yet");
		}
	}

	/**
	 * Implementation of the inherited <code>registered</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == (this.isRegistered)}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public boolean registered() {
		return this.isRegistered;
	}

	/**
	 * Implementation of the inherited <code>registered</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code rc != null}
	 * post	{@code return == (this.currentClass == rc)}
	 * </pre>
	 *
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	@Override
	public boolean registered(RegistrationClass rc) throws UnknownClientException {
		this.ensureRegisteredState();
		return this.currentClass == rc;
	}

	/**
	 * Implementation of the inherited <code>register</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code rc != null}
	 * post	{@code this.currentClass == rc}
	 * post	{@code this.isRegistered == true}
	 * </pre>
	 *
	 * @param rc	the rc used by this operation.
	 * @throws AlreadyRegisteredException	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>modifyServiceClass</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code rc != null}
	 * post	{@code this.currentClass == rc}
	 * </pre>
	 *
	 * @param rc	the rc used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws AlreadyRegisteredException	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>unregister</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.isRegistered == false}
	 * post	{@code this.currentClass == null}
	 * post	{@code this.brokerPublishingInboundURI == null}
	 * </pre>
	 *
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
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

	/**
	 * Return the channel exist value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	{@code return == (this.regOut.channelExist(channel))}
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	public boolean channelExist(String channel) throws Exception {
		return this.regOut.channelExist(channel);
	}

	/**
	 * Return the channel authorised value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	{@code return == (this.regOut.channelAuthorised(this.receptionPortURI, channel))}
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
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

	/**
	 * Return the subscribed value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	{@code return == (this.regOut.subscribed(this.receptionPortURI, channel))}
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>subscribe</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code filter != null}
	 * post	{@code subscribed(channel)}.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param filter	the filter used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>unsubscribe</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	{@code !subscribed(channel)}.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>modifyFilter</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code filter != null}
	 * post	the subscription filter associated with the channel is replaced.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param filter	the filter used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 * @throws NotSubscribedChannelException	if the operation cannot be completed.
	 */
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
