package fr.sorbonne_u.cps.meteo.system;

import java.io.Serializable;

import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI.MultiValuesFilterI;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter.ComparableValueFilter;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter.ComparableValueFilter.Operator;

/** Factory of filters for the meteo application. */
public final class MeteoFilters {
	private MeteoFilters() {
	}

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

	public static MessageFilterI extremeWind(MeteoRegion region, double minSpeed, double minGust) {
		return new MessageFilter(
				new MessageFilter.PropertyFilterI[] { windKindFilter(), regionFilter(region) },
				new MessageFilter.PropertiesFilterI[] {
						new MessageFilter.PropertiesFilter(new WindExtremeMultiFilter(minSpeed, minGust)) },
				null);
	}

	private static MessageFilter.PropertyFilter windKindFilter() {
		return new MessageFilter.PropertyFilter(
				MeteoMessageProperties.KIND,
				new MessageFilter.EqualsValueFilter(MeteoMessageKind.WIND_OBSERVATION));
	}

	private static MessageFilter.PropertyFilter regionFilter(MeteoRegion region) {
		return new MessageFilter.PropertyFilter(
				MeteoMessageProperties.REGION,
				new MessageFilter.EqualsValueFilter(region));
	}

	public static class WindExtremeMultiFilter implements MultiValuesFilterI {
		private static final long serialVersionUID = 1L;
		private final double minSpeed;
		private final double minGust;

		public WindExtremeMultiFilter(double minSpeed, double minGust) {
			this.minSpeed = minSpeed;
			this.minGust = minGust;
		}

		@Override
		public String[] getNames() {
			return new String[] { MeteoMessageProperties.WIND_SPEED, MeteoMessageProperties.GUST };
		}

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
