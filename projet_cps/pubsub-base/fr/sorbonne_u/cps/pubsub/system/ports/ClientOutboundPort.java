package fr.sorbonne_u.cps.pubsub.system.ports;

import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;

public class ClientOutboundPort extends AbstractOutboundPort implements PublishingCI {
	private static final long serialVersionUID = 1L;

	public ClientOutboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, PublishingCI.class, owner);
	}

	@Override
	public void publish(String receptionPortURI, String channel, MessageI message) throws Exception {
		((PublishingCI) this.getConnector()).publish(receptionPortURI, channel, message);
	}

	@Override
	public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages) throws Exception {
		((PublishingCI) this.getConnector()).publish(receptionPortURI, channel, messages);
	}

	@Override
	public void asyncPublishAndNotify(
			String receptionPortURI,
			String channel,
			MessageI message,
			String notificationInbounhdPortURI) throws Exception {
		((PublishingCI) this.getConnector()).asyncPublishAndNotify(
				receptionPortURI,
				channel,
				message,
				notificationInbounhdPortURI);
	}

	@Override
	public void asyncPublishAndNotify(
			String receptionPortURI,
			String channel,
			ArrayList<MessageI> messages,
			String notificationInbounhdPortURI) throws Exception {
		((PublishingCI) this.getConnector()).asyncPublishAndNotify(
				receptionPortURI,
				channel,
				messages,
				notificationInbounhdPortURI);
	}
}
