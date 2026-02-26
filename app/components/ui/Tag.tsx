'use client';

import React from 'react';

interface TagProps {
  label: string;
  variant?: 'primary' | 'secondary';
}

/**
 * Tag Component
 * Small informational label for technologies and skills
 */
const Tag: React.FC<TagProps> = ({ label, variant = 'primary' }) => {
  const variants = {
    primary: 'bg-dark-surface border border-dark-border text-light-muted',
    secondary: 'bg-transparent border border-light-muted text-light-muted',
  };

  return (
    <span className={`${variants[variant]} text-xs px-3 py-1 rounded inline-block`}>
      {label}
    </span>
  );
};

export default Tag;
