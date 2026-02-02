package fr.sorbonne_u.cps.meteo.composants;

import java.io.Serializable;

import fr.sorbonne_u.components.interfaces.OfferedCI;
import fr.sorbonne_u.components.interfaces.RequiredCI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;

public interface EolienneCI extends OfferedCI, RequiredCI {
	public WindDataI getData(Serializable data);
}
