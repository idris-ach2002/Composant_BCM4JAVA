package fr.sorbonne_u.cps.prodcons.plugins;

// Copyright Jacques Malenfant, Sorbonne Universite.
// Jacques.Malenfant@lip6.fr
//
// This software is a computer program whose purpose is to provide a
// basic component programming model to program with components
// distributed applications in the Java programming language.
//
// This software is governed by the CeCILL-C license under French law and
// abiding by the rules of distribution of free software.  You can use,
// modify and/ or redistribute the software under the terms of the
// CeCILL-C license as circulated by CEA, CNRS and INRIA at the following
// URL "http://www.cecill.info".
//
// As a counterpart to the access to the source code and  rights to copy,
// modify and redistribute granted by the license, users are provided only
// with a limited warranty  and the software's author,  the holder of the
// economic rights,  and the successive licensors  have only  limited
// liability. 
//
// In this respect, the user's attention is drawn to the risks associated
// with loading,  using,  modifying and/or developing or reproducing the
// software by the user in light of its specific status of free software,
// that may mean  that it is complicated to manipulate,  and  that  also
// therefore means  that it is reserved for developers  and  experienced
// professionals having in-depth computer knowledge. Users are therefore
// encouraged to load and test the software's suitability as regards their
// requirements in conditions enabling the security of their systems and/or 
// data to be ensured and,  more generally, to use and operate it in the 
// same conditions as regards security. 
//
// The fact that you are presently reading this means that you have had
// knowledge of the CeCILL-C license and that you accept its terms.

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.exceptions.BCMException;
import fr.sorbonne_u.components.exceptions.BCMRuntimeException;
import fr.sorbonne_u.components.reflection.connectors.ReflectionConnector;
import fr.sorbonne_u.components.reflection.interfaces.ReflectionCI;
import fr.sorbonne_u.components.reflection.ports.ReflectionOutboundPort;
import fr.sorbonne_u.cps.prodcons.connections.BulkBoundedBufferTakingConnector;
import fr.sorbonne_u.cps.prodcons.connections.BulkBoundedBufferTakingOutboundPort;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingCI;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingI;
import fr.sorbonne_u.exceptions.PreconditionException;

// -----------------------------------------------------------------------------
/**
 * The class <code>BulkBoundedBufferConsumerPlugin</code> implements a plug-in
 * providing the consumer role in a producer/consumer pattern in BCM4Java,
 * which requires the component interface {@code BulkBoundedBufferTakingCI<T>}.
 *
 * <p><strong>Description</strong></p>
 * 
 * <p>
 * A component in the producer role is only taking data items in the bounded
 * buffer. As such it implements the interface
 * {@code BulkBoundedBufferTakingI<T>} to
 * provide the services to its owner component and it requires the component
 * interface {@code BulkBoundedBufferTakingCI<T>} to connect to the
 * {@code BoundedBufferQueue<T>} component.
 * </p>
 * 
 * <p><strong>Implementation Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p><strong>Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p>Created on : 2026-03-06</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
public class			BulkBoundedBufferConsumerPlugin<T>
extends		AbstractPlugin
implements	BulkBoundedBufferTakingI<T>
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	private static final long							serialVersionUID = 1L;

	/** URI of the reflection inbound port of a component offering the
	 *  component interface {@code BulkBoundedBufferTakingCI}.				*/
	protected String									reflectionInboundPortURI;
	/** outbound port requiring the component interface
	 *  {@code BulkBoundedBufferTakingCI}.									*/
	protected BulkBoundedBufferTakingOutboundPort<T>	takingOutboundPort;

	/** true if the required interface has been added to the owner by
	 *  this plug-in, otherwise false.										*/
	protected boolean									requiredInterfaceAdded;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create a plug-in instance.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	public				BulkBoundedBufferConsumerPlugin()
	{
		super();

		this.requiredInterfaceAdded = false;
	}

	// -------------------------------------------------------------------------
	// Life-cycle methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.components.AbstractPlugin#installOn(fr.sorbonne_u.components.ComponentI)
	 */
	@Override
	public void			installOn(ComponentI owner) throws Exception
	{
		super.installOn(owner);

		if (!this.getOwner().isRequiredInterface(
											BulkBoundedBufferTakingCI.class)) {
			this.addRequiredInterface(BulkBoundedBufferTakingCI.class);
			this.requiredInterfaceAdded = true;
		}
	}

	/**
	 * @see fr.sorbonne_u.components.AbstractPlugin#initialise()
	 */
	@Override
	public void			initialise() throws Exception
	{
		super.initialise();

		assert	this.reflectionInboundPortURI != null :
				new BCMException("this.takingInboundPortURI != null");

		this.takingOutboundPort =
				new BulkBoundedBufferTakingOutboundPort<>(this.getOwner());
		this.takingOutboundPort.publishPort();

		boolean reflectionCIAdded = false;
		if (!this.getOwner().isRequiredInterface(ReflectionCI.class)) {
			this.addRequiredInterface(ReflectionCI.class);
			reflectionCIAdded = true;
		}

		ReflectionOutboundPort rop =
				new ReflectionOutboundPort(getOwner());
		rop.publishPort();
		this.getOwner().doPortConnection(
				rop.getPortURI(),
				this.reflectionInboundPortURI,
				ReflectionConnector.class.getCanonicalName());

		String[] uris = rop.findInboundPortURIsFromInterface(
											BulkBoundedBufferTakingCI.class);
		assert	uris != null && uris.length > 0 :
				new BCMRuntimeException(
						"no inbound port offering "
						+ BulkBoundedBufferTakingCI.class.getSimpleName());

		if (reflectionCIAdded) {
			this.removeRequiredInterface(ReflectionCI.class);
		}

		this.getOwner().doPortConnection(
				this.takingOutboundPort.getPortURI(),
				uris[0],
				BulkBoundedBufferTakingConnector.class.getCanonicalName());
	}

	/**
	 * @see fr.sorbonne_u.components.PluginI#finalise()
	 */
	@Override
	public void			finalise() throws Exception
	{
		this.getOwner().doPortDisconnection(
									this.takingOutboundPort.getPortURI());
		this.takingOutboundPort.unpublishPort();
		
		super.finalise();
	}

	/**
	 * @see fr.sorbonne_u.components.PluginI#uninstall()
	 */
	@Override
	public void			uninstall() throws Exception
	{
		if (this.requiredInterfaceAdded) {
			this.removeRequiredInterface(BulkBoundedBufferTakingCI.class);
		}
		this.takingOutboundPort.destroyPort();
		
		super.uninstall();
	}

	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * set the URI of the reflection inbound port of the component offering the
	 * component interface {@code BulkBoundedBufferTakingCI<T>}.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code reflectionInboundPortURI != null && !reflectionInboundPortURI.isEmpty()}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	URI of the reflection inbound port of the component offering the component interface {@code BulkBoundedBufferTakingCI<T>}.
	 */
	public void			setInboundPortURI(String reflectionInboundPortURI)
	{
		assert	reflectionInboundPortURI != null
										&& !reflectionInboundPortURI.isEmpty() :
				new PreconditionException(
						"reflectionInboundPortURI != null && "
						+ "!reflectionInboundPortURI.isEmpty()");

		this.reflectionInboundPortURI = reflectionInboundPortURI;
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingI#bulkSize()
	 */
	@Override
	public int			bulkSize()
	{
		try {
			assert	this.takingOutboundPort != null &&
											this.takingOutboundPort.connected() :
					new BCMException(
							"this.takingOutboundPort != null && "
							+ "this.takingOutboundPort.connected()");

			return this.takingOutboundPort.bulkSize();
		} catch(Exception e) {
			throw new BCMRuntimeException(e);
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingI#clear()
	 */
	@Override
	public void			clear()
	{
		try {
			assert	this.takingOutboundPort != null &&
											this.takingOutboundPort.connected() :
					new BCMException(
							"this.takingOutboundPort != null && "
							+ "this.takingOutboundPort.connected()");

			this.takingOutboundPort.clear();
		} catch(Exception e) {
			throw new BCMRuntimeException(e);
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingI#size()
	 */
	@Override
	public int			size()
	{
		try {
			assert	this.takingOutboundPort != null &&
											this.takingOutboundPort.connected() :
					new BCMException(
							"this.takingOutboundPort != null && "
							+ "this.takingOutboundPort.connected()");

			return this.takingOutboundPort.size();
		} catch(Exception e) {
			throw new BCMRuntimeException(e);
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingI#take()
	 */
	@Override
	public T[]			take() throws InterruptedException
	{
		try {
			assert	this.takingOutboundPort != null &&
											this.takingOutboundPort.connected() :
					new BCMException(
							"this.takingOutboundPort != null && "
							+ "this.takingOutboundPort.connected()");

			return this.takingOutboundPort.take();
		} catch(Exception e) {
			throw new BCMRuntimeException(e);
		}
	}
}
// -----------------------------------------------------------------------------
