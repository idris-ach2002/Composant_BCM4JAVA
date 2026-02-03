package fr.sorbonne_u.cps.meteo.composants.meteo_station;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

public class MeteoStationOutboundPort extends AbstractOutboundPort implements MeteoStationCI {

	private static final long serialVersionUID = 1L;

	public MeteoStationOutboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, MeteoStationCI.class, owner);
	}

	@Override
	public void sendData(MessageI mes) throws Exception {		
		((MeteoStationCI)this.getConnector()).sendData(mes);
	}

}
