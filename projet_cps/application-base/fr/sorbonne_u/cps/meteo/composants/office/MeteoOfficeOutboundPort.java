package fr.sorbonne_u.cps.meteo.composants.office;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

public class MeteoOfficeOutboundPort extends AbstractOutboundPort implements MeteoOfficeCI {

	private static final long serialVersionUID = 1L;

	public MeteoOfficeOutboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, MeteoOfficeCI.class, owner);
	}

	@Override
	public void alert(MessageI data) throws Exception {
		((MeteoOfficeCI)this.getConnector()).alert(data);
	}

}
