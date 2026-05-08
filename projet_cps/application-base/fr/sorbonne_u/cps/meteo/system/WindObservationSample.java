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
	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Attribute storing the speed associated with this instance.
	 */
	private final double speed;
	/**
	 * Attribute storing the direction deg associated with this instance.
	 */
	private final double directionDeg;
	/**
	 * Attribute storing the gust associated with this instance.
	 */
	private final double gust;

	/**
	 * Create an instance of <code>WindObservationSample</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param speed	the speed used by this operation.
	 * @param directionDeg	the direction deg used by this operation.
	 * @param gust	the gust used by this operation.
	 */
	public WindObservationSample(double speed, double directionDeg, double gust) {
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

	/**
	 * Return the of value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param speed	the speed used by this operation.
	 * @param directionDeg	the direction deg used by this operation.
	 * @param gust	the gust used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static WindObservationSample of(double speed, double directionDeg, double gust) {
		return new WindObservationSample(speed, directionDeg, gust);
	}

	/**
	 * Return the speed value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public double speed() {
		return this.speed;
	}

	/**
	 * Return the direction deg value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public double directionDeg() {
		return this.directionDeg;
	}

	/**
	 * Return the gust value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public double gust() {
		return this.gust;
	}

	/**
	 * Return the to wind data value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param observationPosition	the observation position used by this operation.
	 * @return	the result produced by this operation.
	 */
	public WindDataI toWindData(PositionI observationPosition) {
		return WindData.fromPolar(observationPosition, this.speed, this.directionDeg);
	}

	/**
	 * Implementation of the inherited <code>toString</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public String toString() {
		return "WindObservationSample(speed=" + speed
				+ ", directionDeg=" + directionDeg
				+ ", gust=" + gust + ")";
	}
}
