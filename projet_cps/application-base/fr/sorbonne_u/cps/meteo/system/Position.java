package fr.sorbonne_u.cps.meteo.system;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;

public class Position implements PositionI {
	private static final long serialVersionUID = 1L;
	protected final int x;
	protected final int y;

	public Position(int x, int y) {
		this.x = x;
		this.y = y;
	}

	public int getX() {
		return this.x;
	}

	public int getY() {
		return this.y;
	}

	public int crossProduct(Position other, Position point) {
		if (other == null || point == null) {
			throw new IllegalArgumentException("positions must not be null");
		}
		return (other.x - this.x) * (point.y - this.y) - (other.y - this.y) * (point.x - this.x);
	}

	public static Position requirePosition(PositionI position) {
		if (!(position instanceof Position)) {
			throw new IllegalArgumentException("Unsupported position implementation: " + position);
		}
		return (Position) position;
	}

	@Override
	public boolean equals(PositionI p) {
		if (!(p instanceof Position)) {
			return false;
		}
		Position other = (Position) p;
		return other.x == this.x && other.y == this.y;
	}
}
