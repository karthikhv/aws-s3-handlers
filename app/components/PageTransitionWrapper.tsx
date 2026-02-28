'use client';

import React, { ReactNode } from 'react';

interface PageTransitionWrapperProps {
  children: ReactNode;
}

/**
 * Page Transition Wrapper
 * Simple wrapper without animation to avoid performance issues
 */
export default function PageTransitionWrapper({
  children,
}: PageTransitionWrapperProps) {
  return <main className="pt-20">{children}</main>;
}
