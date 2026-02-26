'use client';

import React from 'react';
import { motion } from 'framer-motion';

interface ProjectCardProps {
  title: string;
  description: string;
  tags: string[];
  index: number;
  linkLabel?: string;
  linkHref?: string;
  isExternal?: boolean;
}

/**
 * ProjectCard Component
 * Displays project information with alternating layout
 * Even indexes: content left, image right
 * Odd indexes: image left, content right
 */
const ProjectCard: React.FC<ProjectCardProps> = ({
  title,
  description,
  tags,
  index,
  linkLabel,
  linkHref,
  isExternal = false,
}) => {
  const isEven = index % 2 === 0;

  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.1, delayChildren: 0.2 },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0, y: 20 },
    visible: { opacity: 1, y: 0, transition: { duration: 0.6 } },
  };

  return (
    <motion.div
      className={`grid grid-cols-1 md:grid-cols-2 gap-8 md:gap-16 py-12 md:py-20 border-b border-dark-border last:border-b-0`}
      initial="hidden"
      whileInView="visible"
      viewport={{ once: true, margin: '-100px' }}
      variants={containerVariants}
    >
      <motion.div
        className={`flex flex-col justify-center ${!isEven && 'md:order-2'}`}
        variants={itemVariants}
      >
        <h3 className="text-2xl md:text-4xl font-bold text-light-text mb-6">{title}</h3>
        <p className="text-light-muted leading-relaxed mb-6">{description}</p>

        {tags.length > 0 && (
          <div className="flex flex-wrap gap-3 mb-8">
            {tags.map((tag, i) => (
              <span
                key={i}
                className="px-3 py-1 text-xs font-medium border border-dark-border rounded text-light-muted"
              >
                {tag}
              </span>
            ))}
          </div>
        )}

        {linkHref && linkLabel && (
          <motion.a
            href={linkHref}
            target={isExternal ? '_blank' : '_self'}
            rel={isExternal ? 'noopener noreferrer' : ''}
            className="inline-flex items-center gap-2 text-light-text font-semibold border-b border-transparent hover:border-light-text transition-all duration-300 w-fit"
            whileHover={{ x: 4 }}
          >
            {linkLabel} →
          </motion.a>
        )}
      </motion.div>

      <motion.div
        className={`${!isEven && 'md:order-1'} bg-dark-surface border border-dark-border rounded p-8 md:p-12 flex items-center justify-center min-h-300`}
        variants={itemVariants}
      >
        <p className="text-light-muted text-center text-sm">Project showcase area</p>
      </motion.div>
    </motion.div>
  );
};

export default ProjectCard;
