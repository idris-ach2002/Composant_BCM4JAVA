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
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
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
	protected RegistrationCI registration;
	protected boolean connected;

	public void setBrokerPublishingInboundURI(String uri) {
		this.brokerPublishingInboundURI = uri;
	}

	public void setReceptionPortURI(String uri) {
		this.receptionPortURI = uri;
	}

	public void setRegistrationServicesReference(RegistrationCI registration) {
		this.registration = registration;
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
		if (this.brokerPublishingInboundURI == null || this.brokerPublishingInboundURI.isEmpty()) {
			throw new IllegalStateException("brokerPublishingInboundURI must be set before installing PublishingPlugin");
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
			if (this.pubOut != null && this.pubOut.connected()) {
				this.getOwner().doPortDisconnection(this.pubOut.getPortURI());
			}
		} catch (Exception ignore) { }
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

	protected void ensureRegistered() throws UnknownClientException {
		if (this.registration == null) {
			throw new UnknownClientException("registration services not set in PublishingPlugin");
		}
		try {
			if (!this.registration.registered(this.receptionPortURI)) {
				throw new UnknownClientException("client not registered: " + this.receptionPortURI);
			}
		} catch (UnknownClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	protected void ensureChannelExists(String channel) throws UnknownChannelException {
		try {
			if (this.registration == null || !this.registration.channelExist(channel)) {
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
			return this.registration != null && this.registration.channelExist(channel);
		} catch (Exception e) {
			return false;
		}
	}

	@Override
	public boolean channelAuthorised(String channel) throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
		this.ensureChannelExists(channel);
		try {
			return this.registration.channelAuthorised(this.receptionPortURI, channel);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void publish(String channel, MessageI message)
	throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.logMessage("[PublishingPlugin] publish one from=" + this.receptionPortURI + " channel=" + channel);
		this.ensureRegistered();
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
		this.logMessage("[PublishingPlugin] publish batch from=" + this.receptionPortURI + " channel=" + channel + " size=" + (messages == null ? 0 : messages.size()));
		this.ensureRegistered();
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
		this.logMessage("[PublishingPlugin] asyncPublishAndNotify one from=" + this.receptionPortURI + " channel=" + channel);
		try {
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
		this.logMessage("[PublishingPlugin] asyncPublishAndNotify batch from=" + this.receptionPortURI + " channel=" + channel + " size=" + (messages == null ? 0 : messages.size()));
		try {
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

	protected void logMessage(String m) {
		try {
			this.getOwner().traceMessage(m + "\n");
		} catch (Exception e) {
			System.out.println(m);
		}
	}

}
