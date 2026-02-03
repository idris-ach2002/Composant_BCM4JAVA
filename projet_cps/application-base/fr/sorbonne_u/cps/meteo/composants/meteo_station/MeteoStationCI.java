package fr.sorbonne_u.cps.meteo.composants.meteo_station;

import fr.sorbonne_u.components.interfaces.OfferedCI;
import fr.sorbonne_u.components.interfaces.RequiredCI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

public interface MeteoStationCI extends OfferedCI, RequiredCI {
	public void sendData(MessageI data) throws Exception;
}
