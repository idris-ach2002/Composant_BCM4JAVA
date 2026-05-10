package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import fr.sorbonne_u.cps.meteo.interfaces.PositionI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;

/** Convex polygonal region. */
public class Region implements RegionI, Serializable {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Polygon vertices delimiting the geographical region.
	 */
	private final List<PositionI> vertices;

	/**
	 * Create an instance of <code>Region</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code this.vertices != null}
	 * </pre>
	 *
	 */
	public Region() {
		this.vertices = new ArrayList<PositionI>();
	}

	/**
	 * Create an instance of <code>Region</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code initialPositions != null}
	 * post	{@code this.vertices != null}
	 * </pre>
	 *
	 * @param initialPositions	the initial positions used by this operation.
	 */
	public Region(List<PositionI> initialPositions) {
		if (initialPositions == null) {
			throw new IllegalArgumentException("initialPositions must not be null");
		}
		this.vertices = new ArrayList<PositionI>(initialPositions);
	}

	/**
	 * Return the rectangle value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code !Double.isNaN(xmin) && xmin >= 0.0}
	 * pre	{@code !Double.isNaN(ymin) && ymin >= 0.0}
	 * pre	{@code !Double.isNaN(xmax)}
	 * pre	{@code !Double.isNaN(ymax)}
	 * post	{@code return == new Region(points)}
	 * </pre>
	 *
	 * @param xmin	the xmin used by this operation.
	 * @param ymin	the ymin used by this operation.
	 * @param xmax	the xmax used by this operation.
	 * @param ymax	the ymax used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static Region rectangle(double xmin, double ymin, double xmax, double ymax) {
		ArrayList<PositionI> points = new ArrayList<PositionI>();
		points.add(new Position(xmin, ymin));
		points.add(new Position(xmax, ymin));
		points.add(new Position(xmax, ymax));
		points.add(new Position(xmin, ymax));
		return new Region(points);
	}

	/**
	 * Execute the <code>addPosition</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code p != null}
	 * post	{@code getPositions().contains(p)}.
	 * </pre>
	 *
	 * @param p	the p used by this operation.
	 */
	public void addPosition(PositionI p) {
		if (p == null) {
			throw new IllegalArgumentException("position must not be null");
		}
		if (!this.vertices.contains(p)) {
			this.vertices.add(p);
		}
	}

	/**
	 * Return the get positions value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == Collections.unmodifiableList(new ArrayList<PositionI>(this.vertices))}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public List<PositionI> getPositions() {
		return Collections.unmodifiableList(new ArrayList<PositionI>(this.vertices));
	}

	/**
	 * Implementation of the inherited <code>in</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code p != null}
	 * post	{@code return} iff the position belongs to the region.
	 * </pre>
	 *
	 * @param p	the p used by this operation.
	 * @return	the result produced by this operation.
	 */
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

	/**
	 * Implementation of the inherited <code>toString</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == "Region" + this.vertices}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public String toString() {
		return "Region" + this.vertices;
	}
}
