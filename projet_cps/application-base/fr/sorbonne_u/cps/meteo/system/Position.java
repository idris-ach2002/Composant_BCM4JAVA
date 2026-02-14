package fr.sorbonne_u.cps.meteo.system;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;

public class Position implements PositionI {
	private static final long serialVersionUID = 1L;
	protected int x;
	protected int y;
	
	public int getX() {
		return x;
	}

	public int getY() {
		return y;
	}

	public Position(int x, int y) {
		this.x = x;
		this.y = y;
	}

	@Override
	public boolean equals(PositionI p) {
		if(p instanceof Position) {
			Position pos = (Position) p;
			return pos.x == this.x && pos.y == this.y;
		}
		return false;
	}

}
