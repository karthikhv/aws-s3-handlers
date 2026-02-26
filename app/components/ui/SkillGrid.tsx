'use client';

import React from 'react';
import { motion } from 'framer-motion';

interface SkillGridProps {
  columns?: 2 | 3;
  children: React.ReactNode;
}

/**
 * SkillGrid Component
 * Grid layout for organizing skills and tech stack
 */
const SkillGrid: React.FC<SkillGridProps> = ({ columns = 2, children }) => {
  const gridClass = columns === 2 ? 'md:grid-cols-2' : 'md:grid-cols-3';

  return (
    <motion.div
      className={`grid grid-cols-1 ${gridClass} gap-8 md:gap-12`}
      initial="hidden"
      whileInView="visible"
      viewport={{ once: true, margin: '-100px' }}
      variants={{
        hidden: { opacity: 0 },
        visible: {
          opacity: 1,
          transition: { staggerChildren: 0.1 },
        },
      }}
    >
      {children}
    </motion.div>
  );
};

export default SkillGrid;

export const SkillCategory: React.FC<{ title: string; items: string[] }> = ({
  title,
  items,
}) => {
  const itemVariants = {
    hidden: { opacity: 0, y: 10 },
    visible: { opacity: 1, y: 0, transition: { duration: 0.5 } },
  };

  return (
    <motion.div variants={itemVariants} className="space-y-4">
      <h4 className="text-lg font-semibold text-light-text border-b border-dark-border pb-3">
        {title}
      </h4>
      <div className="space-y-2">
        {items.map((item, i) => (
          <motion.p
            key={i}
            className="text-light-muted text-sm"
            initial={{ opacity: 0, x: -10 }}
            whileInView={{ opacity: 1, x: 0 }}
            transition={{ delay: i * 0.05 }}
          >
            • {item}
          </motion.p>
        ))}
      </div>
    </motion.div>
  );
};
