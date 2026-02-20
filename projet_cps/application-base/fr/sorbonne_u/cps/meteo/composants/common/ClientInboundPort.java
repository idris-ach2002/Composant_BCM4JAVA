package fr.sorbonne_u.cps.meteo.composants.common;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;

/**
 * Port entrant générique côté client pour recevoir des messages du broker.
 *
 * <p>
 * Avant, ce port faisait des casts vers {@code Eolienne} et connaissait des
 * types métier (WindDataI, etc.)
 * </p>
 *
 * <p>
 * Ici, le port ne fait que déléguer au composant propriétaire via une petite
 * interface Java. Le composant peut donc définir son propre traitement.
 * </p>
 */
public class ClientInboundPort extends AbstractInboundPort implements ReceivingCI {
	private static final long serialVersionUID = 1L;

	@FunctionalInterface
	public static interface MessageHandlerI {
		void handle(String channel, MessageI message) throws Exception;
	}

	public ClientInboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, ReceivingCI.class, owner);
	}

	@Override
	public void receive(String channel, MessageI message) throws RemoteException {
		try {
			this.getOwner().handleRequest(o -> {
				if (o instanceof MessageHandlerI) {
					((MessageHandlerI) o).handle(channel, message);
				}
				return null;
			});
		} catch (Exception ex) {
			ex.printStackTrace();
		}
	}

	@Override
	public void receive(String channel, MessageI[] messages) throws RemoteException {
		if (messages == null) {
			return;
		}
		for (MessageI m : messages) {
			this.receive(channel, m);
		}
	}
}
