'use client';

import React, { ReactNode } from 'react';
import { motion, useScroll, useTransform } from 'framer-motion';

interface ParallaxTextProps {
  children: ReactNode;
  baseVelocity?: number;
  className?: string;
}

const ParallaxText: React.FC<ParallaxTextProps> = ({
  children,
  baseVelocity = -20,
  className = '',
}) => {
  const { scrollY } = useScroll();
  const y = useTransform(
    scrollY,
    [0, 1000],
    [0, baseVelocity],
    { clamp: false }
  );

  return (
    <motion.div style={{ y }} className={className}>
      {children}
    </motion.div>
  );
};

export default ParallaxText;
