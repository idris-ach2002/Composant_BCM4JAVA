package fr.sorbonne_u.cps.pubsub.plugins;

import java.util.ArrayList;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;
import fr.sorbonne_u.cps.pubsub.plugins.interfaces.ClientPublicationI;
import fr.sorbonne_u.cps.pubsub.system.broker.PublishingConnector;
import fr.sorbonne_u.cps.pubsub.system.ports.ClientOutboundPort;

/**
 * The class <code>PublishingPlugin</code> implements one component of the CPS publish/subscribe application.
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
public class PublishingPlugin extends AbstractPlugin implements ClientPublicationI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Outbound port used to publish messages on broker channels.
	 */
	protected ClientOutboundPort pubOut;
	/**
	 * URI assigned to the publishing outbound port.
	 */
	protected String pubOutURI;
	/**
	 * Broker publishing inbound URI targeted by publication requests.
	 */
	protected String brokerPublishingInboundURI;
	/**
	 * Client reception URI attached to outgoing publications.
	 */
	protected String receptionPortURI;
	/**
	 * Notification URI sent with publications for asynchronous failure reports.
	 */
	protected String abnormalTerminationNotificationInboundPortURI;
	/**
	 * Registration plug-in providing publication rights and broker URIs.
	 */
	protected RegistrationPlugin registrationPlugin;

	/**
	 * Execute the <code>setBrokerPublishingInboundURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * post	{@code this.brokerPublishingInboundURI == uri}
	 * </pre>
	 *
	 * @param uri	the uri used by this operation.
	 */
	public void setBrokerPublishingInboundURI(String uri) {
		this.brokerPublishingInboundURI = uri;
	}

	/**
	 * Execute the <code>setReceptionPortURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * post	{@code this.receptionPortURI == uri}
	 * </pre>
	 *
	 * @param uri	the uri used by this operation.
	 */
	public void setReceptionPortURI(String uri) {
		this.receptionPortURI = uri;
	}

	/**
	 * Execute the <code>setRegistrationPlugin</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.registrationPlugin == registrationPlugin}.
	 * </pre>
	 *
	 * @param registrationPlugin	the registration plugin used by this operation.
	 */
	public void setRegistrationPlugin(RegistrationPlugin registrationPlugin) {
		this.registrationPlugin = registrationPlugin;
	}

	/**
	 * Execute the <code>setAbnormalTerminationNotificationInboundPortURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code abnormalTerminationNotificationInboundPortURI != null && !abnormalTerminationNotificationInboundPortURI.isEmpty()}
	 * post	{@code this.abnormalTerminationNotificationInboundPortURI == abnormalTerminationNotificationInboundPortURI}.
	 * </pre>
	 *
	 * @param abnormalTerminationNotificationInboundPortURI	the abnormal termination notification inbound port uri used by this operation.
	 */
	public void setAbnormalTerminationNotificationInboundPortURI(String abnormalTerminationNotificationInboundPortURI) {
		this.abnormalTerminationNotificationInboundPortURI = abnormalTerminationNotificationInboundPortURI;
	}

	/**
	 * Return the get publication services reference value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.pubOut}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public PublishingCI getPublicationServicesReference() {
		return this.pubOut;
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
		this.addRequiredInterface(PublishingCI.class);
		this.pubOutURI = AbstractPort.generatePortURI();
		this.pubOut = new ClientOutboundPort(this.pubOutURI, owner);
		this.pubOut.publishPort();
	}

	/**
	 * Implementation of the inherited <code>initialise</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the required plug-ins and ports are installed on the component.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void initialise() throws Exception {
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
			if (this.pubOut != null && this.pubOut.connected()) {
				this.getOwner().doPortDisconnection(this.pubOut.getPortURI());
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
			if (this.pubOut != null && this.pubOut.connected()) {
				this.getOwner().doPortDisconnection(this.pubOut.getPortURI());
			}
			if (this.pubOut != null) {
				this.pubOut.unpublishPort();
				this.pubOut.destroyPort();
			}
		} finally {
			this.removeRequiredInterface(PublishingCI.class);
		}
		super.uninstall();
	}

	/**
	 * Execute the <code>ensureRegistrationPlugin</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.registrationPlugin != null}.
	 * </pre>
	 *
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected void ensureRegistrationPlugin() throws UnknownClientException {
		if (this.registrationPlugin == null) {
			throw new UnknownClientException("registration plugin not set in PublishingPlugin");
		}
	}

	/**
	 * Execute the <code>ensureRegistered</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the client is registered in the broker.
	 * </pre>
	 *
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected void ensureRegistered() throws UnknownClientException {
		this.ensureRegistrationPlugin();
		if (!this.registrationPlugin.registered()) {
			throw new UnknownClientException("client not registered: " + this.receptionPortURI);
		}
	}

	/**
	 * Return the resolve publishing inbound uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected String resolvePublishingInboundURI() throws UnknownClientException {
		if (this.brokerPublishingInboundURI != null && !this.brokerPublishingInboundURI.isEmpty()) {
			return this.brokerPublishingInboundURI;
		}
		this.ensureRegistrationPlugin();
		String uri = this.registrationPlugin.getBrokerPublishingInboundURI();
		if (uri == null || uri.isEmpty()) {
			throw new UnknownClientException("no broker publishing URI available; register first");
		}
		return uri;
	}

	/**
	 * Execute the <code>ensureConnected</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.brokerPublishingInboundURI == targetURI}
	 * </pre>
	 *
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected void ensureConnected() throws UnknownClientException {
		String targetURI = this.resolvePublishingInboundURI();
		try {
			if (this.pubOut.connected()) {
				String currentTarget = this.pubOut.getServerPortURI();
				if (targetURI.equals(currentTarget)) {
					return;
				}
				this.getOwner().doPortDisconnection(this.pubOut.getPortURI());
			}
			this.getOwner().doPortConnection(
					this.pubOut.getPortURI(),
					targetURI,
					PublishingConnector.class.getCanonicalName());
			this.brokerPublishingInboundURI = targetURI;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Execute the <code>ensureChannelExists</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	{@code channelExist(channel)}.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	protected void ensureChannelExists(String channel)
	throws UnknownClientException, UnknownChannelException {
		this.ensureRegistrationPlugin();
		try {
			if (!this.registrationPlugin.channelExist(channel)) {
				throw new UnknownChannelException(channel);
			}
		} catch (UnknownChannelException e) {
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
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	{@code return} iff the channel exists.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public boolean channelExist(String channel) {
		try {
			return this.registrationPlugin != null && this.registrationPlugin.channelExist(channel);
		} catch (Exception e) {
			return false;
		}
	}

	/**
	 * Implementation of the inherited <code>channelAuthorised</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	{@code return == (this.registrationPlugin.channelAuthorised(channel))}
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	@Override
	public boolean channelAuthorised(String channel)
	throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
		this.ensureChannelExists(channel);
		return this.registrationPlugin.channelAuthorised(channel);
	}

	/**
	 * Implementation of the inherited <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	@Override
	public void publish(String channel, MessageI message)
	throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.ensureRegistered();
		this.ensureConnected();
		this.ensureChannelExists(channel);
		if (!this.channelAuthorised(channel)) {
			throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
		}
		try {
			this.pubOut.publish(this.receptionPortURI, channel, message);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	@Override
	public void publish(String channel, ArrayList<MessageI> messages)
	throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.ensureRegistered();
		this.ensureConnected();
		this.ensureChannelExists(channel);
		if (!this.channelAuthorised(channel)) {
			throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
		}
		try {
			this.pubOut.publish(this.receptionPortURI, channel, messages);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 */
	@Override
	public void asyncPublishAndNotify(String channel, MessageI message) {
		try {
			this.ensureRegistered();
			this.ensureConnected();
			this.ensureChannelExists(channel);
			if (!this.channelAuthorised(channel)) {
				throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
			}
			if (this.abnormalTerminationNotificationInboundPortURI == null
					|| this.abnormalTerminationNotificationInboundPortURI.isEmpty()) {
				this.pubOut.publish(this.receptionPortURI, channel, message);
			} else {
				this.pubOut.asyncPublishAndNotify(
						this.receptionPortURI,
						channel,
						message,
						this.abnormalTerminationNotificationInboundPortURI);
			}
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 */
	@Override
	public void asyncPublishAndNotify(String channel, ArrayList<MessageI> messages) {
		try {
			this.ensureRegistered();
			this.ensureConnected();
			this.ensureChannelExists(channel);
			if (!this.channelAuthorised(channel)) {
				throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
			}
			if (this.abnormalTerminationNotificationInboundPortURI == null
					|| this.abnormalTerminationNotificationInboundPortURI.isEmpty()) {
				this.pubOut.publish(this.receptionPortURI, channel, messages);
			} else {
				this.pubOut.asyncPublishAndNotify(
						this.receptionPortURI,
						channel,
						messages,
						this.abnormalTerminationNotificationInboundPortURI);
			}
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}
}
