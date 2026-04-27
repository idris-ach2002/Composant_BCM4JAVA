package fr.sorbonne_u.cps.meteo.system;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;

/**
 * Immutable two-dimensional position used by the application scenario.
 *
 * Computations needed by regions and wind turbines are provided here to avoid
 * leaking coordinates outside the value object.
 */
public class Position implements PositionI {
	private static final long serialVersionUID = 1L;

	private final double x;
	private final double y;

	public Position(int x, int y) {
		this((double) x, (double) y);
	}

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

	public double distanceTo(PositionI other) {
		Position p = asPosition(other);
		double dx = p.x - this.x;
		double dy = p.y - this.y;
		return Math.sqrt(dx * dx + dy * dy);
	}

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

	public boolean sameCoordinates(PositionI other) {
		if (!(other instanceof Position)) {
			return false;
		}
		Position p = (Position) other;
		return Double.compare(this.x, p.x) == 0 && Double.compare(this.y, p.y) == 0;
	}

	private static Position asPosition(PositionI p) {
		if (!(p instanceof Position)) {
			throw new IllegalArgumentException("unsupported PositionI implementation: " + p);
		}
		return (Position) p;
	}

	@Override
	public boolean equals(PositionI p) {
		return sameCoordinates(p);
	}

	@Override
	public boolean equals(Object obj) {
		return obj instanceof Position && sameCoordinates((Position) obj);
	}

	@Override
	public int hashCode() {
		long xBits = Double.doubleToLongBits(this.x);
		long yBits = Double.doubleToLongBits(this.y);
		int result = (int) (xBits ^ (xBits >>> 32));
		result = 31 * result + (int) (yBits ^ (yBits >>> 32));
		return result;
	}

	@Override
	public String toString() {
		return "Position(" + this.x + ", " + this.y + ")";
	}
}
