package fr.sorbonne_u.cps.meteo.system;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;

public class WindData implements WindDataI {
	
	private static final long serialVersionUID = 1L;
	private PositionI position;
	private double x;
	private double y;
	private double force;

	@Override
	public PositionI getPosition() {
		return position;
	}

	@Override
	public double xComponent() {
		return x;
	}

	@Override
	public double yComponent() {
		return y;
	}

	@Override
	public double force() {
		return force;
	}

}
