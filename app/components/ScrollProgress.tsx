'use client';

import React from 'react';
import { motion, useScroll } from 'framer-motion';

const ScrollProgress: React.FC = () => {
  const { scrollYProgress } = useScroll();
  return (
    <motion.div
      style={{ scaleX: scrollYProgress }}
      className="fixed top-0 left-0 right-0 h-1 origin-left bg-gradient-to-r from-gray-400 via-gray-200 to-white z-50"
    />
  );
};

export default ScrollProgress;
