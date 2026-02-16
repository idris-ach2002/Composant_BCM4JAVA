package fr.sorbonne_u.cps.meteo.composants.plugins.client;

import fr.sorbonne_u.cps.meteo.composants.eolienne.Eolienne;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

public class EolienneReceivingPlugin extends ReceivingPlugin {
	private static final long serialVersionUID = 1L;

	@Override
	protected void processOne(String channel, MessageI message) throws Exception {
		Eolienne e = (Eolienne) this.getOwner();

		e.traceMessage("Eolienne plugin received channel=" + channel
				+ " payload=" + (message != null && message.getPayload() != null
					? message.getPayload().getClass().getSimpleName()
					: "null")
				+ "\n");

		if (message != null && message.getPayload() instanceof WindDataI) {
			e.acceptWindData((WindDataI) message.getPayload());
			e.computeResultingWind();
		}
	}
}
