package fr.sorbonne_u.cps.meteo.system;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;

/** Immutable wind vector observed at a station position. */
public class WindData implements WindDataI {
	private static final long serialVersionUID = 1L;

	private final PositionI position;
	private final double x;
	private final double y;
	private final double force;

	public WindData(PositionI position, double x, double y) {
		if (position == null) {
			throw new IllegalArgumentException("position must not be null");
		}
		if (Double.isNaN(x) || Double.isNaN(y)) {
			throw new IllegalArgumentException("wind components must be numbers");
		}
		this.position = position;
		this.x = x;
		this.y = y;
		this.force = Math.sqrt(x * x + y * y);
	}

	public static WindDataI fromPolar(PositionI position, double speed, double directionDeg) {
		if (Double.isNaN(speed) || speed < 0.0) {
			throw new IllegalArgumentException("speed must be positive");
		}
		double theta = Math.toRadians(directionDeg);
		return new WindData(position, speed * Math.cos(theta), speed * Math.sin(theta));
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

	@Override
	public String toString() {
		return "WindData(position=" + position + ", x=" + x + ", y=" + y + ", force=" + force + ")";
	}
}
