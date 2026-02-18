package fr.sorbonne_u.cps.pubsub.deployment;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.cps.meteo.composants.eolienne.Eolienne;
import fr.sorbonne_u.cps.meteo.composants.meteo_station.MeteoStation;
import fr.sorbonne_u.cps.meteo.composants.office.MeteoOffice;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;

public class CVM extends fr.sorbonne_u.components.cvm.AbstractCVM {

	private static final int NB_METEO_STATION = 2;

	public CVM() throws Exception {
		super();
	}

	public static void main(String[] args) {
		try {
			CVM c = new CVM();
			c.startStandardLifeCycle(480000L);
			System.exit(0);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void deploy() throws Exception {
		String uriBroker = AbstractComponent.createComponent(
				Broker.class.getCanonicalName(),
				new Object[] {});
		assert this.isDeployedComponent(uriBroker);
		System.out.println("Broker passed");

		// NOTE: nos composants Meteo* et Eolienne ont des constructeurs sans
		// paramètres. Les anciens paramètres (x,y,...) faisaient planter le
		// déploiement par reflection (fenêtre qui s'ouvre puis fermeture immédiate).
		String uri = AbstractComponent.createComponent(
				Eolienne.class.getCanonicalName(),
				new Object[] {});
		assert this.isDeployedComponent(uri);
		
		System.out.println("Eolienne passed");


		for (int i = 0; i < NB_METEO_STATION; i++) {
			uri = AbstractComponent.createComponent(
					MeteoStation.class.getCanonicalName(),
					new Object[] {0, i});
			assert this.isDeployedComponent(uri);
			System.out.println("MeteoStation" + (i+1) +" passed");
		}

		uri = AbstractComponent.createComponent(
				MeteoOffice.class.getCanonicalName(),
				new Object[] {});
		assert this.isDeployedComponent(uri);
		System.out.println("MeteoOffice passed");


		super.deploy();
	}
}
