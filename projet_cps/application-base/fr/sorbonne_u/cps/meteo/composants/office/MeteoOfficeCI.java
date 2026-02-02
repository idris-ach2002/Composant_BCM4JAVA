package fr.sorbonne_u.cps.meteo.composants.office;

import fr.sorbonne_u.components.interfaces.OfferedCI;
import fr.sorbonne_u.components.interfaces.RequiredCI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

public interface MeteoOfficeCI extends OfferedCI, RequiredCI {
	public void alert(MessageI data) throws Exception;
}
