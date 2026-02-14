package fr.sorbonne_u.cps.meteo.composants.common;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;

/**
 * Simple inbound port for ReceivingCI that prints received messages.
 * Used by publishers (stations/office) just to be able to register.
 */
public class PrintingReceivingInboundPort extends AbstractInboundPort implements ReceivingCI {
	private static final long serialVersionUID = 1L;

	public PrintingReceivingInboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, ReceivingCI.class, owner);
	}

	@Override
	public void receive(String channel, MessageI message) throws RemoteException {
		try {
			this.getOwner().handleRequest(o -> {
				o.traceMessage("[" + o.getClass().getSimpleName() + "] received on " + channel + ": "
						+ message.getPayload() + "\n");
				return null;
			});
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void receive(String channel, MessageI[] messages) throws RemoteException {
		for (MessageI m : messages) {
			receive(channel, m);
		}
	}
}
