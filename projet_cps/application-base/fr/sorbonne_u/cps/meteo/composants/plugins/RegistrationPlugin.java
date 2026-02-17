package fr.sorbonne_u.cps.meteo.composants.plugins;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;
import fr.sorbonne_u.cps.pubsub.system.broker.RegistrationConnector;
import fr.sorbonne_u.cps.pubsub.system.ports.RegistrationOutboundPort;

public class RegistrationPlugin extends	AbstractPlugin{// -------------------------------------------------------------------------
	// Plug-in variables and constants
	// -------------------------------------------------------------------------

	private static final long		serialVersionUID = 1L;
	/** the outbound port used to connect then client to the broker to publish data.		*/

	protected RegistrationOutboundPort regOut;
	protected String regOutURI;


	// -------------------------------------------------------------------------
	// Life cycle
	// -------------------------------------------------------------------------

	/** La bonne partie pour créer , initialiser et publier les ports
	 */
	@Override
	public void			installOn(ComponentI owner)
	throws Exception
	{
		super.installOn(owner);
		// Add interfaces and create ports
		this.addRequiredInterface(RegistrationCI.class);
		
		this.regOutURI = AbstractPort.generatePortURI();
		this.regOut = new RegistrationOutboundPort(regOutURI, owner);
		this.regOut.publishPort();
	}

	/**
		Permet d'initialiser le contenu de plugin et de connecter ses ports
	 */
	@Override
	public void			initialise() throws Exception
	{
		this.getOwner().doPortConnection(
					this.regOut.getPortURI(),
					Broker.registrationPortURI(),
					RegistrationConnector.class.getCanonicalName());
		super.initialise();
	}

	/**
	 * Permet de déconnecter le port d'enregistrement
	 */
	@Override
	public void			finalise() throws Exception
	{
		this.getOwner().doPortDisconnection(this.regOut.getPortURI());
	}

	/**
	 * permet de dépublier et détruire les ports en questions en plus 
	 * enlever les contrats des interfaces requises et offertes
	 */
	@Override
	public void			uninstall() throws Exception
	{
		this.regOut.unpublishPort();
		this.regOut.destroyPort();
		this.removeRequiredInterface(RegistrationCI.class);
	}

	// -------------------------------------------------------------------------
	// Plug-in services implementation
	// -------------------------------------------------------------------------

	/**
	 * return a reference of the given type allowing the client to call the
	 * services of the registration part.
	 * 
	 * <p><strong>Description</strong></p>
	 * 
	 * This method returns the reference to the outbound port, but hiding this
	 * representation to the client.

	 * @return	a reference that can be used by the client to call the services of the server component.
	 */
	public RegistrationCI	getRegistrationServicesReference()
	{
		return this.regOut;
	}
	
	public String getRegistrationURI() throws Exception {
		return regOut.getPortURI();
	}
	
	/**
	 * 
	 * @param inPortURI
	 * @param channel
	 * @param filter
	 * @throws Exception
	 * 
	 * Cette méthode permet de se s'abonner à un canal pour recevoir les données depuis ce dernier
	 */
	public void subscribe(String inPortURI, String channel, MessageFilterI filter) throws Exception {
		regOut.subscribe(inPortURI, channel, filter);
	}
	
	/**
	 * 
	 * @param inPort
	 * @param cl
	 * @return
	 * @throws Exception
	 * Cette méthode permet de se s'enregistrer auprès du broker
	 */
	public String register(String inPort, RegistrationClass cl) throws Exception{
		return this.regOut.register(inPort, cl);
	}

}
