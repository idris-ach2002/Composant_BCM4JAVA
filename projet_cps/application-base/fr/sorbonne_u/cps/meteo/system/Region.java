package fr.sorbonne_u.cps.meteo.system;

import java.util.ArrayList;
import java.util.List;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

public class Region implements RegionI {
	private static final long serialVersionUID = 1L;
	private final List<PositionI> positions;

	public Region() {
		this.positions = new ArrayList<PositionI>();
	}

	public Region(List<PositionI> initialPositions) {
		this.positions = new ArrayList<PositionI>(initialPositions == null ? new ArrayList<PositionI>() : initialPositions);
	}

	public void addPosition(PositionI p) {
		if (p != null && !this.positions.contains(p)) {
			this.positions.add(p);
		}
	}

	public List<PositionI> getPositions() {
		return new ArrayList<PositionI>(this.positions);
	}

	@Override
	public boolean in(PositionI p) {
		if (p == null || this.positions.size() < 3) {
			return false;
		}

		Position point = Position.requirePosition(p);
		boolean positive = false;
		boolean negative = false;
		int n = this.positions.size();

		for (int i = 0; i < n; i++) {
			Position a = Position.requirePosition(this.positions.get(i));
			Position b = Position.requirePosition(this.positions.get((i + 1) % n));
			int cross = a.crossProduct(b, point);
			if (cross > 0) {
				positive = true;
			} else if (cross < 0) {
				negative = true;
			}
			if (positive && negative) {
				return false;
			}
		}
		return true;
	}
}
