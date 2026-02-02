package fr.sorbonne_u.cps.meteo.composants;

import java.io.Serializable;

import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;

public class EolienneInboundPort extends AbstractInboundPort implements EolienneCI {

	private static final long serialVersionUID = 1L;

	public EolienneInboundPort(Eolienne owner) throws Exception {
		super(EolienneCI.class, owner);
	}

	public EolienneInboundPort(String uri, Eolienne owner) throws Exception {
		super(uri, EolienneCI.class, owner);
	}

	@Override
	public WindDataI getData(Serializable data) {
		return null;
	}
}
