package fr.sorbonne_u.cps.meteo.system;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.WindDataI;

/** Immutable wind vector observed at a station position. */
public class WindData implements WindDataI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Map position at which the wind vector was observed.
	 */
	private final PositionI position;
	/**
	 * Horizontal coordinate or vector component represented by this value.
	 */
	private final double x;
	/**
	 * Vertical coordinate or vector component represented by this value.
	 */
	private final double y;
	/**
	 * Wind force associated with the vector components.
	 */
	private final double force;

	/**
	 * Create an instance of <code>WindData</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code position != null}
	 * pre	{@code !Double.isNaN(x)}
	 * pre	{@code !Double.isNaN(y)}
	 * post	{@code this.position == position}
	 * post	{@code this.x == x}
	 * post	{@code this.y == y}
	 * </pre>
	 *
	 * @param position	the position used by this operation.
	 * @param x	the x used by this operation.
	 * @param y	the y used by this operation.
	 */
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

	/**
	 * Return the from polar value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code position != null}
	 * pre	{@code !Double.isNaN(speed) && speed >= 0.0}
	 * pre	{@code !Double.isNaN(directionDeg)}
	 * post	{@code return == new WindData(position, speed * Math.cos(theta), speed * Math.sin(theta))}
	 * </pre>
	 *
	 * @param position	the position used by this operation.
	 * @param speed	the speed used by this operation.
	 * @param directionDeg	the direction deg used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static WindDataI fromPolar(PositionI position, double speed, double directionDeg) {
		if (Double.isNaN(speed) || speed < 0.0) {
			throw new IllegalArgumentException("speed must be positive");
		}
		double theta = Math.toRadians(directionDeg);
		return new WindData(position, speed * Math.cos(theta), speed * Math.sin(theta));
	}

	/**
	 * Implementation of the inherited <code>getPosition</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == position}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public PositionI getPosition() {
		return position;
	}

	/**
	 * Implementation of the inherited <code>xComponent</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == x}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public double xComponent() {
		return x;
	}

	/**
	 * Implementation of the inherited <code>yComponent</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == y}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public double yComponent() {
		return y;
	}

	/**
	 * Implementation of the inherited <code>force</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == force}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public double force() {
		return force;
	}

	/**
	 * Implementation of the inherited <code>toString</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == "WindData(position=" + position + ", x=" + x + ", y=" + y + ", force=" + force + ")"}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public String toString() {
		return "WindData(position=" + position + ", x=" + x + ", y=" + y + ", force=" + force + ")";
	}
}
