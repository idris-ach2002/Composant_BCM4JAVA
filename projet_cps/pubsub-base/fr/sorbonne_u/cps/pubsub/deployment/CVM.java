package fr.sorbonne_u.cps.pubsub.deployment;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;

public class CVM extends fr.sorbonne_u.components.cvm.AbstractCVM {

	public CVM() throws Exception {
		super();
	}

	@Override
	public void deploy() throws Exception {
		String uri = AbstractComponent.createComponent(Broker.class.getCanonicalName(), new Object[] {});
		assert this.isDeployedComponent(uri);
		super.deploy();
	}
	
	public static void main(String[] args)
	{
		try {
			CVM c = new CVM();
			c.startStandardLifeCycle(1000L);
			Thread.sleep(2000L);
			System.exit(0);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

}
