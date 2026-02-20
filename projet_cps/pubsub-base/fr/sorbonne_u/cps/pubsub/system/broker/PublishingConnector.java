package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;

/** Connector forwarding calls of {@link PublishingCI}. */
public class PublishingConnector extends AbstractConnector implements PublishingCI {
	@Override
	public void publish(String receptionPortURI, String channel, MessageI message)
			throws UnknownChannelException, RemoteException {
		try {
			((PublishingCI) this.offering).publish(receptionPortURI, channel, message);
		} catch (UnknownChannelException | RemoteException e) {
			throw e;
		}
	}

	@Override
	public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages)
			throws UnknownChannelException, RemoteException {
		try {
			((PublishingCI) this.offering).publish(receptionPortURI, channel, messages);
		} catch (UnknownChannelException | RemoteException e) {
			throw e;
		}
	}
}
