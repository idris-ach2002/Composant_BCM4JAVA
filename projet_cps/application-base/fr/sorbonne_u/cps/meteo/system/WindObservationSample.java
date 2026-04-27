package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;

/**
 * Deterministic sample used by scenarios instead of raw double arrays or random
 * values. Angles are expressed in meteorological test degrees in the trigonometric
 * convention used by the WindData vector.
 */
public final class WindObservationSample implements Serializable {
	private static final long serialVersionUID = 1L;

	private final double speed;
	private final double directionDeg;
	private final double gust;

	private WindObservationSample(double speed, double directionDeg, double gust) {
		if (Double.isNaN(speed) || speed < 0.0) {
			throw new IllegalArgumentException("speed must be a positive number");
		}
		if (Double.isNaN(directionDeg) || directionDeg < 0.0 || directionDeg >= 360.0) {
			throw new IllegalArgumentException("directionDeg must be in [0, 360)");
		}
		if (Double.isNaN(gust) || gust < speed) {
			throw new IllegalArgumentException("gust must be greater than or equal to speed");
		}
		this.speed = speed;
		this.directionDeg = directionDeg;
		this.gust = gust;
	}

	public static WindObservationSample of(double speed, double directionDeg, double gust) {
		return new WindObservationSample(speed, directionDeg, gust);
	}

	public double speed() {
		return this.speed;
	}

	public double directionDeg() {
		return this.directionDeg;
	}

	public double gust() {
		return this.gust;
	}

	public WindDataI toWindData(PositionI observationPosition) {
		return WindData.fromPolar(observationPosition, this.speed, this.directionDeg);
	}

	@Override
	public String toString() {
		return "WindObservationSample(speed=" + speed
				+ ", directionDeg=" + directionDeg
				+ ", gust=" + gust + ")";
	}
}
