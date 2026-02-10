package fr.sorbonne_u.cps.meteo.composants.eolienne;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;

public class EolienneInboundPort extends AbstractInboundPort implements ReceivingCI {

	private static final long serialVersionUID = 1L;

	public EolienneInboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, ReceivingCI.class, owner);
	}

	@Override
	public void receive(String channel, MessageI message) throws RemoteException {
		try {
			this.getOwner().handleRequest(o -> {
				Eolienne e = (Eolienne) o;

				e.traceMessage("EolienneInboundPort.receive(channel=" + channel + ", payload="
						+ (message != null ? message.getPayload().getClass().getSimpleName() : "null") + ")\n");

				if (message != null && message.getPayload() instanceof WindDataI) {
					e.acceptWindData((WindDataI) message.getPayload());
					e.computeResultingWind();
				}
				return null;
			});
		} catch (Exception ex) {
			ex.printStackTrace();
		}
	}

	@Override
	public void receive(String channel, MessageI[] messages) throws RemoteException {
		if (messages == null) return;
		for (MessageI m : messages) {
			this.receive(channel, m);
		}
	}
}
