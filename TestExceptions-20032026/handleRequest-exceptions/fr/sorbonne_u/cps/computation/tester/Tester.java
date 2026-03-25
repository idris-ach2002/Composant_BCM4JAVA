package fr.sorbonne_u.cps.computation.tester;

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

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.computation.calc.exceptions.NegativeResultException;
import fr.sorbonne_u.cps.computation.tester.connection.ArithmeticOperationsOutboundPort;
import fr.sorbonne_u.cps.computation.tester.exceptions.DivideBy0Exception;
import fr.sorbonne_u.cps.computation.tester.interfaces.ArithmeticOperationsServicesCI;
import fr.sorbonne_u.exceptions.PreconditionException;

// -----------------------------------------------------------------------------
/**
 * The class <code>Tester</code> implements a component that tests the
 * {@code Calculator} component and the use of exceptions when calling
 * services synchronously.
 *
 * <p><strong>Description</strong></p>
 * 
 * <p><strong>Implementation Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// TODO	// no more invariant
 * </pre>
 * 
 * <p><strong>Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// TODO	// no more invariant
 * </pre>
 * 
 * <p>Created on : 2026-03-23</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
// -----------------------------------------------------------------------------
@RequiredInterfaces(required = {ArithmeticOperationsServicesCI.class})
// -----------------------------------------------------------------------------
public class		Tester
extends		AbstractComponent
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	protected ArithmeticOperationsOutboundPort port;
	protected double[] myvector = new double[] {-1.0, 2.0, 3.0, 4.0, 5.0};
	
	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	protected		Tester(String portURI) throws Exception
	{
		super(1, 0);

		this.port = new ArithmeticOperationsOutboundPort(portURI, this);
		this.port.publishPort();
		this.toggleTracing();
	}

	// -------------------------------------------------------------------------
	// Life-cycle methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#execute()
	 */
	@Override
	public void		execute() throws Exception
	{
		double result = 0.0;
		try {
			// throws an Assertion error with cause PreconditionException
			result = this.port.adding(-1.0, 2.0);
		} catch (Throwable e) {
			try {
				throw e.getCause();
			} catch(PreconditionException pe) {
				System.out.println("adding(-1.0, 2.0) correctly throws: " + pe);
			} catch (Throwable e1) {
				e1.printStackTrace();
			}
		}
		try {
			// throws a service specific exception NegativeResultException
			result = this.port.subtracting(3.0, 5.0);
		} catch (NegativeResultException e) {
			System.out.println("subtracting(3.0, 5.0) correctly throws: " + e);
		}
		try {
			// throws a service specific exception DivideBy0Exception
			result = this.port.dividing(3.0, 0.0);
		} catch (DivideBy0Exception e) {
			System.out.println("dividing(3.0, 0.0) correctly throws: " + e);
		}
		System.out.println("the result remains 0, result = " + result);
	}

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#finalise()
	 */
	@Override
	public void		finalise() throws Exception
	{
		this.doPortDisconnection(this.port.getPortURI());
		super.finalise();
	}

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#shutdown()
	 */
	@Override
	public void		shutdown() throws ComponentShutdownException
	{
		try {
			this.port.unpublishPort();
		} catch (Exception e) {
			throw new ComponentShutdownException(e);
		}
		super.shutdown();
	}
}
// -----------------------------------------------------------------------------
