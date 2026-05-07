package fr.sorbonne_u.cps.pubsub.test;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Arrays;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import fr.sorbonne_u.cps.meteo.system.Position;
import fr.sorbonne_u.cps.meteo.system.Region;
import fr.sorbonne_u.cps.meteo.interfaces.PositionI;

/**
 * The class <code>RegionTest</code> documents the role played by this type
 * in the CPS component-based publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
 * <p>This type is part of the documented project sources and follows the
 * contract-oriented documentation style used by the provided interfaces.</p>
 *
 * <p><strong>Implementation Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no implementation invariant.
 * </pre>
 *
 * <p><strong>Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no invariant.
 * </pre>
 */
public class RegionTest {

	/**
	 * Attribute storing the region associated with this instance.
	 */
	private Region region;

	/**
	 * Execute the <code>setUp</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	@BeforeEach
	public void setUp() {
		// Définir un carré simple pour le test : (0,0), (0,10), (10,10), (10,0)
		region = new Region(
				Arrays.asList(new Position(0, 0), new Position(0, 10), new Position(10, 10), new Position(10, 0)));
	}

	/**
	 * Execute the <code>testPointInside</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	@Test
	public void testPointInside() {
		PositionI inside1 = new Position(5, 5);
		PositionI inside2 = new Position(1, 1);
		PositionI inside3 = new Position(9, 9);

		assertTrue(region.in(inside1), "Point (5,5) devrait être à l'intérieur");
		assertTrue(region.in(inside2), "Point (1,1) devrait être à l'intérieur");
		assertTrue(region.in(inside3), "Point (9,9) devrait être à l'intérieur");
	}

	/**
	 * Execute the <code>testPointOutside</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	@Test
	public void testPointOutside() {
		PositionI outside1 = new Position(-1, 5);
		PositionI outside2 = new Position(5, 11);
		PositionI outside3 = new Position(15, 0);

		assertFalse(region.in(outside1), "Point (-1,5) devrait être à l'extérieur");
		assertFalse(region.in(outside2), "Point (5,11) devrait être à l'extérieur");
		assertFalse(region.in(outside3), "Point (15,0) devrait être à l'extérieur");
	}

	/**
	 * Execute the <code>testPointOnEdge</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	@Test
	public void testPointOnEdge() {
		PositionI edge1 = new Position(0, 5);
		PositionI edge2 = new Position(10, 10);
		PositionI edge3 = new Position(5, 0);

		assertTrue(region.in(edge1), "Point sur l'arête (0,5) devrait être à l'intérieur");
		assertTrue(region.in(edge2), "Point sur l'arête (10,10) devrait être à l'intérieur");
		assertTrue(region.in(edge3), "Point sur l'arête (5,0) devrait être à l'intérieur");
	}

	/**
	 * Execute the <code>testEmptyRegion</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	@Test
	public void testEmptyRegion() {
		Region emptyRegion = new Region();
		PositionI point = new Position(0, 0);
		assertFalse(emptyRegion.in(point), "Aucune position dans la région ne doit renvoyer false");
	}

	/**
	 * Execute the <code>testAddPosition</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	@Test
	public void testAddPosition() {
		Region r = new Region();
		PositionI p = new Position(3, 4);
		r.addPosition(p);
		assertTrue(r.getPositions().contains(p), "La position ajoutée doit être dans la liste");
	}

	/**
	 * Execute the <code>testTriangle</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	@Test
	public void testTriangle() {
		Region triangle = new Region(Arrays.asList(new Position(0, 0), new Position(5, 0), new Position(2, 4)));
		assertTrue(triangle.in(new Position(2, 1)), "Point à l'intérieur du triangle");
		assertFalse(triangle.in(new Position(5, 5)), "Point à l'extérieur du triangle");
	}

	/**
	 * Execute the <code>testPentagon</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	@Test
	public void testPentagon() {
		Region pentagon = new Region(Arrays.asList(new Position(0, 0), new Position(2, 4), new Position(5, 5),
				new Position(6, 2), new Position(3, -1)));
		assertTrue(pentagon.in(new Position(3, 2)), "Point à l'intérieur du pentagone");
		assertFalse(pentagon.in(new Position(6, 6)), "Point à l'extérieur du pentagone");
	}
}
