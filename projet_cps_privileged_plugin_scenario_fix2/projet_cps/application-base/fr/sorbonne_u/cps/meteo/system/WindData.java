package fr.sorbonne_u.cps.meteo.system;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;


public class WindData implements WindDataI {

	private static final long serialVersionUID = 1L;

	private final PositionI position;
	private final double x;
	private final double y;
	private final double force;

	public WindData(PositionI position, double x, double y) {
		assert position != null;

		this.position = position;
		this.x = x;
		this.y = y;
		this.force = Math.sqrt(x * x + y * y);
	}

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

