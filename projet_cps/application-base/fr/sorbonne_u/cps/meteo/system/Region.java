package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

/** Convex polygonal region. */
public class Region implements RegionI, Serializable {
	private static final long serialVersionUID = 1L;

	private final List<PositionI> vertices;

	public Region() {
		this.vertices = new ArrayList<PositionI>();
	}

	public Region(List<PositionI> initialPositions) {
		if (initialPositions == null) {
			throw new IllegalArgumentException("initialPositions must not be null");
		}
		this.vertices = new ArrayList<PositionI>(initialPositions);
	}

	public static Region rectangle(double xmin, double ymin, double xmax, double ymax) {
		ArrayList<PositionI> points = new ArrayList<PositionI>();
		points.add(new Position(xmin, ymin));
		points.add(new Position(xmax, ymin));
		points.add(new Position(xmax, ymax));
		points.add(new Position(xmin, ymax));
		return new Region(points);
	}

	public void addPosition(PositionI p) {
		if (p == null) {
			throw new IllegalArgumentException("position must not be null");
		}
		if (!this.vertices.contains(p)) {
			this.vertices.add(p);
		}
	}

	public List<PositionI> getPositions() {
		return Collections.unmodifiableList(new ArrayList<PositionI>(this.vertices));
	}

	@Override
	public boolean in(PositionI p) {
		if (p == null || this.vertices.size() < 3) {
			return false;
		}

		boolean positive = false;
		boolean negative = false;
		for (int i = 0; i < this.vertices.size(); i++) {
			Position a = (Position) this.vertices.get(i);
			PositionI b = this.vertices.get((i + 1) % this.vertices.size());
			double cross = a.signedAreaTwice(b, p);
			if (cross > 0.0) {
				positive = true;
			} else if (cross < 0.0) {
				negative = true;
			}
			if (positive && negative) {
				return false;
			}
		}
		return true;
	}

	@Override
	public String toString() {
		return "Region" + this.vertices;
	}
}
