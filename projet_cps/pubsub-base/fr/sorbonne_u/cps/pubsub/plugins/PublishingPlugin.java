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

public class PublishingPlugin extends AbstractPlugin implements ClientPublicationI {
	private static final long serialVersionUID = 1L;

	protected ClientOutboundPort pubOut;
	protected String pubOutURI;
	protected String brokerPublishingInboundURI;
	protected String receptionPortURI;
	protected String abnormalTerminationNotificationInboundPortURI;
	protected RegistrationPlugin registrationPlugin;

	public void setBrokerPublishingInboundURI(String uri) {
		this.brokerPublishingInboundURI = uri;
	}

	public void setReceptionPortURI(String uri) {
		this.receptionPortURI = uri;
	}

	public void setRegistrationPlugin(RegistrationPlugin registrationPlugin) {
		this.registrationPlugin = registrationPlugin;
	}

	public void setAbnormalTerminationNotificationInboundPortURI(String abnormalTerminationNotificationInboundPortURI) {
		this.abnormalTerminationNotificationInboundPortURI = abnormalTerminationNotificationInboundPortURI;
	}

	public PublishingCI getPublicationServicesReference() {
		return this.pubOut;
	}

	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addRequiredInterface(PublishingCI.class);
		this.pubOutURI = AbstractPort.generatePortURI();
		this.pubOut = new ClientOutboundPort(this.pubOutURI, owner);
		this.pubOut.publishPort();
	}

	@Override
	public void initialise() throws Exception {
		super.initialise();
	}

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

	protected void ensureRegistrationPlugin() throws UnknownClientException {
		if (this.registrationPlugin == null) {
			throw new UnknownClientException("registration plugin not set in PublishingPlugin");
		}
	}

	protected void ensureRegistered() throws UnknownClientException {
		this.ensureRegistrationPlugin();
		if (!this.registrationPlugin.registered()) {
			throw new UnknownClientException("client not registered: " + this.receptionPortURI);
		}
	}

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

	@Override
	public boolean channelExist(String channel) {
		try {
			return this.registrationPlugin != null && this.registrationPlugin.channelExist(channel);
		} catch (Exception e) {
			return false;
		}
	}

	@Override
	public boolean channelAuthorised(String channel)
	throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
		this.ensureChannelExists(channel);
		return this.registrationPlugin.channelAuthorised(channel);
	}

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
