package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI.MultiValuesFilterI;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter.ComparableValueFilter;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter.ComparableValueFilter.Operator;

/** Factory of filters for the meteo application. */
public final class MeteoFilters {
	/**
	 * Create an instance of <code>MeteoFilters</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code getClass() == MeteoFilters.class}
	 * </pre>
	 *
	 */
	private MeteoFilters() {
	}

	/**
	 * Return the alerts for region value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code region != null}
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @param region	the region used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static MessageFilterI alertsForRegion(MeteoRegion region) {
		return new MessageFilter(
				new MessageFilter.PropertyFilterI[] {
						new MessageFilter.PropertyFilter(
								MeteoMessageProperties.KIND,
								new MessageFilter.EqualsValueFilter(MeteoMessageKind.METEO_ALERT)),
						new MessageFilter.PropertyFilter(
								MeteoMessageProperties.REGION,
								new MessageFilter.EqualsValueFilter(region)),
						new MessageFilter.PropertyFilter(
								MeteoMessageProperties.LEVEL,
								new MessageFilter.AnyValueFilter()) },
				null,
				null);
	}

	/**
	 * Return the wind for region with minimum speed value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code region != null}
	 * pre	{@code !Double.isNaN(minSpeed) && minSpeed >= 0.0}
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @param region	the region used by this operation.
	 * @param minSpeed	the min speed used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static MessageFilterI windForRegionWithMinimumSpeed(MeteoRegion region, double minSpeed) {
		return new MessageFilter(
				new MessageFilter.PropertyFilterI[] {
						windKindFilter(),
						regionFilter(region),
						new MessageFilter.PropertyFilter(
								MeteoMessageProperties.WIND_SPEED,
								new ComparableValueFilter<Double>(Double.valueOf(minSpeed), Operator.GREATER_OR_EQUAL)) },
				null,
				null);
	}

	/**
	 * Return the wind for region direction window value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code region != null}
	 * pre	{@code !Double.isNaN(minSpeed) && minSpeed >= 0.0}
	 * pre	{@code !Double.isNaN(minDirectionDeg)}
	 * pre	{@code !Double.isNaN(maxDirectionDeg)}
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @param region	the region used by this operation.
	 * @param minSpeed	the min speed used by this operation.
	 * @param minDirectionDeg	the min direction deg used by this operation.
	 * @param maxDirectionDeg	the max direction deg used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static MessageFilterI windForRegionDirectionWindow(
			MeteoRegion region,
			double minSpeed,
			double minDirectionDeg,
			double maxDirectionDeg) {
		return new MessageFilter(
				new MessageFilter.PropertyFilterI[] {
						windKindFilter(),
						regionFilter(region),
						new MessageFilter.PropertyFilter(
								MeteoMessageProperties.WIND_SPEED,
								new ComparableValueFilter<Double>(Double.valueOf(minSpeed), Operator.GREATER_OR_EQUAL)),
						new MessageFilter.PropertyFilter(
								MeteoMessageProperties.DIRECTION_DEG,
								new ComparableValueFilter<Double>(Double.valueOf(minDirectionDeg), Operator.GREATER_OR_EQUAL)),
						new MessageFilter.PropertyFilter(
								MeteoMessageProperties.DIRECTION_DEG,
								new ComparableValueFilter<Double>(Double.valueOf(maxDirectionDeg), Operator.LESS_OR_EQUAL)) },
				null,
				null);
	}

	/**
	 * Return the coastal gust value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code region != null}
	 * pre	{@code !Double.isNaN(minGust) && minGust >= 0.0}
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @param region	the region used by this operation.
	 * @param minGust	the min gust used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static MessageFilterI coastalGust(MeteoRegion region, double minGust) {
		return new MessageFilter(
				new MessageFilter.PropertyFilterI[] {
						windKindFilter(),
						regionFilter(region),
						new MessageFilter.PropertyFilter(
								MeteoMessageProperties.GUST,
								new ComparableValueFilter<Double>(Double.valueOf(minGust), Operator.GREATER_OR_EQUAL)) },
				null,
				null);
	}

	/**
	 * Return the extreme wind value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code region != null}
	 * pre	{@code !Double.isNaN(minSpeed) && minSpeed >= 0.0}
	 * pre	{@code !Double.isNaN(minGust) && minGust >= 0.0}
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @param region	the region used by this operation.
	 * @param minSpeed	the min speed used by this operation.
	 * @param minGust	the min gust used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static MessageFilterI extremeWind(MeteoRegion region, double minSpeed, double minGust) {
		return new MessageFilter(
				new MessageFilter.PropertyFilterI[] { windKindFilter(), regionFilter(region) },
				new MessageFilter.PropertiesFilterI[] {
						new MessageFilter.PropertiesFilter(new WindExtremeMultiFilter(minSpeed, minGust)) },
				null);
	}

	/**
	 * Return the wind kind filter value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	private static MessageFilter.PropertyFilter windKindFilter() {
		return new MessageFilter.PropertyFilter(
				MeteoMessageProperties.KIND,
				new MessageFilter.EqualsValueFilter(MeteoMessageKind.WIND_OBSERVATION));
	}

	/**
	 * Return the region filter value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code region != null}
	 * post	{@code return == new MessageFilter.PropertyFilter( MeteoMessageProperties.REGION, new MessageFilter.EqualsValueFilter(region))}
	 * </pre>
	 *
	 * @param region	the region used by this operation.
	 * @return	the result produced by this operation.
	 */
	private static MessageFilter.PropertyFilter regionFilter(MeteoRegion region) {
		return new MessageFilter.PropertyFilter(
				MeteoMessageProperties.REGION,
				new MessageFilter.EqualsValueFilter(region));
	}

	/**
	 * The class <code>WindExtremeMultiFilter</code> implements one component of the CPS publish/subscribe application.
	 *
	 * <p><strong>Description</strong></p>
	 *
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
	public static class WindExtremeMultiFilter implements MultiValuesFilterI {
		/**
		 * Serialization identifier used to preserve binary compatibility.
		 */
		private static final long serialVersionUID = 1L;
		/**
		 * Minimum sustained wind speed required by this filter.
		 */
		private final double minSpeed;
		/**
		 * Minimum gust speed required by this filter.
		 */
		private final double minGust;

		/**
		 * Create an instance of <code>WindExtremeMultiFilter</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code !Double.isNaN(minSpeed) && minSpeed >= 0.0}
		 * pre	{@code !Double.isNaN(minGust) && minGust >= 0.0}
		 * post	{@code this.minSpeed == minSpeed}
		 * post	{@code this.minGust == minGust}
		 * </pre>
		 *
		 * @param minSpeed	the min speed used by this operation.
		 * @param minGust	the min gust used by this operation.
		 */
		public WindExtremeMultiFilter(double minSpeed, double minGust) {
			this.minSpeed = minSpeed;
			this.minGust = minGust;
		}

		/**
		 * Implementation of the inherited <code>getNames</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code return == new String[] { MeteoMessageProperties.WIND_SPEED, MeteoMessageProperties.GUST }}
		 * </pre>
		 *
		 * @return	the result produced by this operation.
		 */
		@Override
		public String[] getNames() {
			return new String[] { MeteoMessageProperties.WIND_SPEED, MeteoMessageProperties.GUST };
		}

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code values != null}
		 * post	{@code return} iff the tested value satisfies this filter.
		 * </pre>
		 *
		 * @param values	the values used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(Serializable... values) {
			if (values == null || values.length != 2) {
				return false;
			}
			if (!(values[0] instanceof Double) || !(values[1] instanceof Double)) {
				return false;
			}
			double speed = ((Double) values[0]).doubleValue();
			double gust = ((Double) values[1]).doubleValue();
			return speed >= this.minSpeed && gust >= this.minGust;
		}
	}
}
