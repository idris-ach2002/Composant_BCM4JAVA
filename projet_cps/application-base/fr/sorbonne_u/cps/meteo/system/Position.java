package fr.sorbonne_u.cps.meteo.system;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;

/**
 * Immutable two-dimensional position used by the application scenario.
 *
 * Computations needed by regions and wind turbines are provided here to avoid
 * leaking coordinates outside the value object.
 */
public class Position implements PositionI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Horizontal coordinate or vector component represented by this value.
	 */
	private final double x;
	/**
	 * Vertical coordinate or vector component represented by this value.
	 */
	private final double y;

	/**
	 * Create an instance of <code>Position</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code getClass() == Position.class}
	 * </pre>
	 *
	 * @param x	the x used by this operation.
	 * @param y	the y used by this operation.
	 */
	public Position(int x, int y) {
		this((double) x, (double) y);
	}

	/**
	 * Create an instance of <code>Position</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code !Double.isNaN(x)}
	 * pre	{@code !Double.isNaN(y)}
	 * post	{@code this.x == x}
	 * post	{@code this.y == y}
	 * </pre>
	 *
	 * @param x	the x used by this operation.
	 * @param y	the y used by this operation.
	 */
	public Position(double x, double y) {
		if (Double.isNaN(x) || Double.isNaN(y)) {
			throw new IllegalArgumentException("coordinates must be numbers");
		}
		this.x = x;
		this.y = y;
	}

	/** Kept for compatibility with existing tests; application code should prefer methods below. */
	public int getX() {
		return (int) Math.round(this.x);
	}

	/** Kept for compatibility with existing tests; application code should prefer methods below. */
	public int getY() {
		return (int) Math.round(this.y);
	}

	/**
	 * Return the distance to value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code other != null}
	 * post	{@code !Double.isNaN(return)}
	 * </pre>
	 *
	 * @param other	the other used by this operation.
	 * @return	the result produced by this operation.
	 */
	public double distanceTo(PositionI other) {
		Position p = asPosition(other);
		double dx = p.x - this.x;
		double dy = p.y - this.y;
		return Math.sqrt(dx * dx + dy * dy);
	}

	/**
	 * Return the squared distance to value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code other != null}
	 * post	{@code !Double.isNaN(return)}
	 * </pre>
	 *
	 * @param other	the other used by this operation.
	 * @return	the result produced by this operation.
	 */
	public double squaredDistanceTo(PositionI other) {
		Position p = asPosition(other);
		double dx = p.x - this.x;
		double dy = p.y - this.y;
		return dx * dx + dy * dy;
	}

	/**
	 * Return the signed cross product (b - this) x (c - this).
	 */
	public double signedAreaTwice(PositionI b, PositionI c) {
		Position pb = asPosition(b);
		Position pc = asPosition(c);
		return (pb.x - this.x) * (pc.y - this.y)
				- (pb.y - this.y) * (pc.x - this.x);
	}

	/**
	 * Return the same coordinates value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code other != null}
	 * post	{@code return} iff both coordinates are equal.
	 * </pre>
	 *
	 * @param other	the other used by this operation.
	 * @return	the result produced by this operation.
	 */
	public boolean sameCoordinates(PositionI other) {
		if (!(other instanceof Position)) {
			return false;
		}
		Position p = (Position) other;
		return Double.compare(this.x, p.x) == 0 && Double.compare(this.y, p.y) == 0;
	}

	/**
	 * Return the as position value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code p != null}
	 * post	{@code return == (Position) p}
	 * </pre>
	 *
	 * @param p	the p used by this operation.
	 * @return	the result produced by this operation.
	 */
	private static Position asPosition(PositionI p) {
		if (!(p instanceof Position)) {
			throw new IllegalArgumentException("unsupported PositionI implementation: " + p);
		}
		return (Position) p;
	}

	/**
	 * Implementation of the inherited <code>equals</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code p != null}
	 * post	{@code return == (sameCoordinates(p))}
	 * </pre>
	 *
	 * @param p	the p used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public boolean equals(PositionI p) {
		return sameCoordinates(p);
	}

	/**
	 * Implementation of the inherited <code>equals</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == (obj instanceof Position && sameCoordinates((Position) obj))}
	 * </pre>
	 *
	 * @param obj	the obj used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public boolean equals(Object obj) {
		return obj instanceof Position && sameCoordinates((Position) obj);
	}

	/**
	 * Implementation of the inherited <code>hashCode</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code equals(p) => return == p.hashCode()} for any non-null {@code p}.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public int hashCode() {
		long xBits = Double.doubleToLongBits(this.x);
		long yBits = Double.doubleToLongBits(this.y);
		int result = (int) (xBits ^ (xBits >>> 32));
		result = 31 * result + (int) (yBits ^ (yBits >>> 32));
		return result;
	}

	/**
	 * Implementation of the inherited <code>toString</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == "Position(" + this.x + ", " + this.y + ")"}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public String toString() {
		return "Position(" + this.x + ", " + this.y + ")";
	}
}
