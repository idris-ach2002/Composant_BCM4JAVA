package fr.sorbonne_u.cps.pubsub.system.broker;

import java.util.ArrayList;

import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;

public class PublishingConnector extends AbstractConnector implements PublishingCI {
	@Override
	public void publish(String receptionPortURI, String channel, MessageI message) throws Exception {
		((PublishingCI) this.offering).publish(receptionPortURI, channel, message);
	}

	@Override
	public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages) throws Exception {
		((PublishingCI) this.offering).publish(receptionPortURI, channel, messages);
	}

	@Override
	public void asyncPublishAndNotify(
			String receptionPortURI,
			String channel,
			MessageI message,
			String notificationInbounhdPortURI) throws Exception {
		((PublishingCI) this.offering).asyncPublishAndNotify(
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
		((PublishingCI) this.offering).asyncPublishAndNotify(
				receptionPortURI,
				channel,
				messages,
				notificationInbounhdPortURI);
	}
}
