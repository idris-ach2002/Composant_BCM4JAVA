package fr.sorbonne_u.cps.prodcons.connections;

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

import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI;

// -----------------------------------------------------------------------------
/**
 * The class <code>BulkBoundedBufferPuttingConnector</code> implements a
 * connector for the component interface {@code BulkBoundedBufferPuttingCI<T>}.
 *
 * <p><strong>Description</strong></p>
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
 * <p>Created on : 2026-02-27</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
public class			BulkBoundedBufferPuttingConnector<T>
extends		AbstractConnector
implements	BulkBoundedBufferPuttingCI<T>
{
	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI#capacity()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public int			capacity() throws Exception
	{
		return ((BulkBoundedBufferPuttingCI<T>)this.offering).capacity();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI#clear()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public void			clear() throws Exception
	{
		((BulkBoundedBufferPuttingCI<T>)this.offering).clear();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI#size()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public int			size() throws Exception
	{
		return ((BulkBoundedBufferPuttingCI<T>)this.offering).size();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI#put(java.lang.Object)
	 */
	@SuppressWarnings("unchecked")
	@Override
	public void			put(T element) throws Exception
	{
		((BulkBoundedBufferPuttingCI<T>)this.offering).put(element);
	}
}
// -----------------------------------------------------------------------------
