package fr.sorbonne_u.cps.meteo.composants;

import java.io.Serializable;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.interfaces.RequiredCI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;

public class EolienneOutboundPort extends AbstractOutboundPort implements EolienneCI {
	
	private static final long serialVersionUID = 1L;

	// TODO
	public EolienneOutboundPort(Class<? extends RequiredCI> implementedInterface, ComponentI owner) throws Exception {
		super(implementedInterface, owner);
	}

	@Override
	public WindDataI getData(Serializable data) {
		// TODO Auto-generated method stub
		return null;
	}

}
